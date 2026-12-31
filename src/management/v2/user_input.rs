use std::collections::BTreeMap;
use std::fs;
use std::fs::File;
use std::fs::OpenOptions;
use std::path::Path;
use std::path::PathBuf;

use anyhow::Context;
use chrono::Utc;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use crate::config::paths::runtime_dir;
use crate::management::v2::model::MAX_SAFE_SEQUENCE;
use crate::management::v2::native_requests::canonical_request_sha256;

pub mod image_steering;
mod sql;
mod enqueue;

// Mark only busy reads/openers and failed BEGINs of a nested store.
// Never replay a proof insert, COMMIT error, or an arbitrary queue failure.
#[derive(Debug)]
pub(crate) enum QueueDependency {
    ColdAssistant,
    Writer(PathBuf, std::time::Duration),
}

impl std::fmt::Display for QueueDependency {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("owner input dependency not ready")
    }
}

impl std::error::Error for QueueDependency {}

impl QueueDependency {
    pub(crate) fn before_write(self, error: impl Into<anyhow::Error>) -> anyhow::Error {
        let error = error.into();
        if crate::store::sqlite_contention::is_busy(&error) {
            error.context(self)
        } else {
            error
        }
    }
}

#[cfg(test)]
thread_local! {
    static ON_DEPENDENCY_BUSY: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
    static ON_BUS_PROJECTION: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn hold_dependency(
    repo: std::rc::Rc<UserInputRepository>, blocker: rusqlite::Connection, other: UserInputSubmitParams,
) {
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    ON_DEPENDENCY_BUSY.with(|hook| hook.set(Some(Box::new(move || {
        // The competing database is still busy. Another session can use the
        // exact same queue writer before we allow the retry to proceed.
        assert!(repo.db.try_write(|_| Ok(())).unwrap().is_some());
        assert_eq!(repo.register_identity("other", &other).unwrap(), ClientIdentityDecision::New);
        repo.enqueue("other", "thread", "request", &other).unwrap();
        repo.pause("other", "manual", None).unwrap();
        blocker.execute_batch("ROLLBACK").unwrap();
    }))));
}

fn retry_dependency<T>(mut write: impl FnMut() -> anyhow::Result<T>) -> anyhow::Result<T> {
    let started = std::time::Instant::now();
    for _ in 0..8 {
        let error = match write() {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        // StoreDb has rolled back and returned the queue writer. Probe the
        // other database alone, then re-read the queue and all revisions.
        match error.downcast_ref::<QueueDependency>() {
            Some(QueueDependency::ColdAssistant) => {
                crate::personal_assistants::Store::open_default()?;
            }
            Some(QueueDependency::Writer(path, timeout)) => {
                #[cfg(test)]
                if let Some(hook) = ON_DEPENDENCY_BUSY.with(|slot| slot.take()) {
                    hook();
                }
                let remaining = timeout.saturating_sub(started.elapsed());
                if remaining.is_zero() { return Err(error); }
                let mut db = rusqlite::Connection::open_with_flags(
                    path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
                )?;
                db.busy_timeout(remaining)?;
                crate::platform::lock_accounting::runtime::Immediate::begin(
                    &mut db, "owner_input_dependency",
                )?.rollback()?;
            }
            None => return Err(error),
        }
    }
    write()
}

/// Input ledger writers for the owner's runtime paths (block C2, 054 §2.9),
/// re-exported for the app-server side; no-ops while the switch is off.
pub mod ledger {
    pub use super::super::input_ledger_owner::{
        already_in_context, bind_sending_generation, held_expired, held_unknown, is_owner_user_item, lease_reason, materialize, native_accepted,
        native_failed, native_refused, native_sending, native_unknown, note_host_busy, note_wait_reason, observe_user_item,
        refusal_reason, with_offline_start,
    };
}

const USER_INPUT_STATE_FILE: &str = "user-input-state.json";
const USER_INPUT_LOCK_FILE: &str = "user-input-state.lock";

static USER_INPUT_REPOSITORY: super::process_repository::ProcessRepository<UserInputRepository> =
    super::process_repository::ProcessRepository::new();

/// Shared by native submit/flush, ingress, asks, revert and queue mutations.
/// The exclusive reservation spans durable/native settlement; its metadata
/// mutex is held only during admission/completion, never during callers' IO.
pub fn session_input_lock(session: &str) -> anyhow::Result<std::sync::Arc<super::session_coordination::OperationLane>> {
    super::session_coordination::session_lane(session)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueRevisionConflict {
    pub expected: u64,
    pub current: u64,
}

impl std::fmt::Display for QueueRevisionConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "queue revision conflict: expected {}, current {}",
            self.expected, self.current
        )
    }
}

impl std::error::Error for QueueRevisionConflict {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueMoveError {
    NotFound(String),
    AdmissionNotFound(String),
    DeliveryBlocked(String),
    PassingNotAllowed,
}

impl std::fmt::Display for QueueMoveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PassingNotAllowed => write!(f, "moving ahead of a non-owner item is disabled"),
            Self::AdmissionNotFound(id) => write!(f, "admission item {id} does not exist"),
            Self::NotFound(id) => write!(f, "queue item {id} does not exist"),
            Self::DeliveryBlocked(id) => write!(f, "queue item {id} already has a native delivery"),
        }
    }
}

impl std::error::Error for QueueMoveError {}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UserInputOriginKind {
    Android,
    Backend,
    Tui,
    AgentBus,
    Automation,
    Other,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct UserInputOrigin {
    pub kind: UserInputOriginKind,
    pub client_id: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UserInputStrategy {
    Auto,
    Queue,
    Interrupt,
}

/// Explicit owner consent for this exact delegation turn. Never persisted on a queue item.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OwnerJoinDelegation {
    pub ask_id: String,
    pub attempt: u32,
    pub expected_turn_id: String,
    pub runtime_generation: u64,
}

pub fn parse_owner_join(value: &Value) -> Result<OwnerJoinDelegation, String> {
    let join: OwnerJoinDelegation = serde_json::from_value(value.clone())
        .map_err(|_| "joinDelegation requires askId, attempt, expectedTurnId and runtimeGeneration".to_string())?;
    if join.ask_id.is_empty() || join.expected_turn_id.is_empty() || join.attempt == 0
        || join.runtime_generation == 0 || join.runtime_generation > MAX_SAFE_SEQUENCE {
        return Err("joinDelegation requires non-empty ids and positive safe integers".into());
    }
    Ok(join)
}

#[derive(Debug, Clone, PartialEq)]
pub struct UserInputSubmitParams {
    pub interrupt_send: Option<super::input_interrupt_send::InterruptSendMany>,
    pub client_user_message_id: String,
    pub origin: UserInputOrigin,
    pub strategy: UserInputStrategy,
    pub input: Vec<Value>,
    pub expected_turn_id: Option<String>,
    pub join_delegation: Option<OwnerJoinDelegation>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct UserInputSubmitCommand {
    pub management_request_id: String,
    pub cutex_session_id: String,
    pub thread_id: String,
    pub params: UserInputSubmitParams,
}

#[derive(PartialEq)]
struct OwnerSubmitIdentity {
    session: String,
    thread: String,
    request: String,
    message: String,
}

thread_local! {
    static FRESH_OWNER_SUBMIT: std::cell::RefCell<Option<OwnerSubmitIdentity>> = const { std::cell::RefCell::new(None) };
}

impl UserInputSubmitCommand {
    fn submit_identity(&self) -> OwnerSubmitIdentity {
        OwnerSubmitIdentity {
            session: self.cutex_session_id.clone(),
            thread: self.thread_id.clone(),
            request: self.management_request_id.clone(),
            message: self.params.client_user_message_id.clone(),
        }
    }

    pub fn has_fresh_registration_proof(&self) -> bool {
        FRESH_OWNER_SUBMIT.with(|current| current.borrow().as_ref().is_some_and(|proof|
            proof.session == self.cutex_session_id && proof.thread == self.thread_id
                && proof.request == self.management_request_id
                && proof.message == self.params.client_user_message_id))
    }
}

/// Scope the proof that the ingress first registered this exact input.
/// The route still checks its current delivery and queue under the lane.
pub fn with_owner_submit_registration<T>(
    fresh: bool,
    command: UserInputSubmitCommand,
    submit: impl FnOnce(UserInputSubmitCommand) -> T,
) -> T {
    struct Restore(Option<OwnerSubmitIdentity>);
    impl Drop for Restore {
        fn drop(&mut self) {
            FRESH_OWNER_SUBMIT.with(|current| { current.replace(self.0.take()); });
        }
    }
    let _restore = Restore(FRESH_OWNER_SUBMIT.with(|current|
        current.replace(fresh.then(|| command.submit_identity()))));
    submit(command)
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UserInputDisposition {
    Started,
    Steered,
    Queued,
    Deduplicated,
    /// Waiting for the host authority fence in the owner admission worker
    /// (`owner-admission-held-v1`; only for clients that sent `allowHeld`).
    Held,
}

/// Whether an idle owner input may start a turn now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerStart {
    Ready,
    /// A lease, pause, ride-along or earlier owner item goes first.
    Blocked,
    /// A committed admission snapshot was unavailable. Retry scheduled.
    Deferred,
}

/// Why `owner_may_flush` refused, as an input ledger waiting reason (054
/// §2.4). An ask queued ahead (no lease yet) is reported as
/// `delegationLease`: it takes the lease next and §2.4 has no closer code.
fn owner_block_reason(state: &crate::asks::store::AskState, session: &str, admission: &super::admission::AdmissionSnapshot) -> &'static str {
    use crate::asks::model::LeaseHolder;
    if crate::asks::agent_pause::is_paused(state, session) {
        return "paused";
    }
    if let Some(lease) = state.leases.get(session) {
        return match lease.holder {
            LeaseHolder::Ask { .. } => "delegationLease",
            LeaseHolder::Event { .. } => "eventLease",
            LeaseHolder::Owner => "turnRunning",
        };
    }
    if admission.next_step.iter().any(|item| item.eligible) {
        return "rideAlongAhead";
    }
    match admission.items.iter().find(|item| item.state == "waiting") {
        Some(item) if item.kind == "owner" => "ownerQueueAhead",
        _ => "delegationLease",
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct UserInputSubmitExecution {
    pub passive_notes: Option<crate::app_server::pre_turn_notes::Report>,
    pub disposition: UserInputDisposition,
    pub app_server_accepted: bool,
    pub native_request_id: Option<Value>,
    pub native_method: Option<String>,
    pub turn_id: Option<String>,
    pub queue: Option<UserInputQueueItem>,
    /// The item waits in a paused queue (`cutex/turn/stop`): it goes out
    /// only after `cutex/userInput/queue/resume` or an explicit flush.
    /// Result field `paused` (with `queue`).
    pub queue_paused: bool,
    /// Refused explicit join retained as ordinary queued owner input.
    pub join_refusal: Option<String>,
    /// Why a `queued` submit waits (`queue_order::QUEUED_REASONS`); result
    /// field `queuedReason` (`owner-admission-busy-v1`). Not persisted.
    pub queued_reason: Option<&'static str>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct UserInputExecutionError {
    pub stage: String,
    pub code: String,
    pub message: String,
    pub retryable: bool,
    pub details: Value,
    pub outcome_unknown: bool,
}

impl std::fmt::Display for UserInputExecutionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for UserInputExecutionError {}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct UserInputQueueItem {
    pub queue_id: String,
    pub client_user_message_id: String,
    pub origin: UserInputOrigin,
    pub input: Vec<Value>,
    pub position: u64,
    pub revision: u64,
    pub state: String,
    pub created_at: String,
    pub updated_at: String,
    /// Sent even while the queue is paused: input that `startIfOffline`
    /// queued only because the runtime was offline (it is not a queued
    /// follow-up, so a stop must not hold it back).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub bypass_pause: bool,
    /// Listing only (never stored): `sending` / `unknown` while an earlier
    /// native send of this item is unresolved. Such an item is not resent
    /// automatically and holds the queue until it resolves or is removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<String>,
}

/// Why and when a session's queue stopped auto-flushing. While a pause is
/// recorded, Cutex never starts a queued item by itself (turn completion,
/// idle status and runtime connect all skip it, except `bypass_pause` items);
/// an explicit `cutex/userInput/queue/flush` still sends the front item, and
/// `cutex/userInput/queue/resume` clears the pause. An emptied queue drops
/// its pause. Persisted with the queue, so it survives daemon restarts.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct UserInputQueuePause {
    pub paused_at: String,
    /// `interrupted` (`cutex/turn/stop`) or `manual` (`cutex/userInput/queue/pause`).
    pub reason: String,
    #[serde(default)]
    pub turn_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum QueuePauseDecision {
    Paused {
        pause: UserInputQueuePause,
        revision: u64,
    },
    AlreadyPaused {
        pause: UserInputQueuePause,
        revision: u64,
    },
    /// Nothing queued: there is nothing to hold back, so no pause is recorded.
    Empty { revision: u64 },
}

#[derive(Debug, Clone, PartialEq)]
pub enum QueueEnqueueDecision {
    Queued(UserInputQueueItem),
    Deduplicated(UserInputQueueItem),
    ClientMessageConflict,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ClientIdentityDecision {
    New,
    Existing,
    Conflict,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct StoredQueueItem {
    #[serde(default,skip_serializing_if="Option::is_none")]
    admission:Option<super::input_ledger_owner::SourceAdmission>,
    management_request_id: String,
    thread_id: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    permanent_failure: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry: Option<QueueRetry>,
    item: UserInputQueueItem,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct QueueRetry {
    failures: usize,
    not_before: chrono::DateTime<Utc>,
}

const QUEUE_RETRY_DELAYS: [i64; 3] = [2, 8, 30];

pub enum QueueSendHold {
    Failed,
    Backoff(chrono::DateTime<Utc>),
}

impl StoredQueueItem {
    fn held(&self, now: chrono::DateTime<Utc>) -> bool {
        self.permanent_failure || self.retry.as_ref().is_some_and(|retry| retry.not_before > now)
    }
}

pub const IDENTITY_RETENTION_DAYS: i64 = 30;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ClientInputIdentity {
    canonical_sha256: String,
    first_seen_at: String,
    /// Native delivery of this input (C-010). Absent: never sent to native,
    /// or the last send was refused. Older cutex versions ignore the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delivery: Option<InputDelivery>,
    /// The input can be restored only if Stop proves this accepted steer was unread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stop_steer: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_instruction_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_instruction_owner: Option<bool>,
    #[serde(default,skip_serializing_if="std::ops::Not::not")]
    owner_image_source: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_image_merge: Option<String>,
}

pub struct StopSteerCandidate {
    pub id: String,
    pub delivery: InputDelivery,
    pub payload: Value,
}

enum EnqueueMode<'a> {
    Ordinary,
    Submit,
    UnreadSteer(&'a InputDelivery),
    Interrupted {
        expected: Option<&'a InputDelivery>,
        history_check: Option<&'a InputDelivery>,
    },
}

pub(crate) struct OwnerInstructionDelivery {
    pub canonical_sha256: String,
    pub delivery: Option<InputDelivery>,
    pub owner_instruction_token: Option<String>,
    pub owner_authenticated: Option<bool>,
    pub owner_image_source: bool,
    pub owner_image_merge: Option<String>,
}

/// What cutex knows about delivering one clientUserMessageId to native.
///
/// The native history alone cannot deduplicate a retry: right after
/// `turn/start` / `turn/steer` is accepted, `thread/read` can list the turn
/// before it lists the userMessage carrying the clientId, so a retry in that
/// window was sent again (Kutex C-010). The delivery is recorded under the
/// user-input store lock: `sending` *before* the native request goes out
/// (the reservation), then `accepted` or `unknown`, or cleared on a definite
/// refusal.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum InputDelivery {
    /// A native request is (or was, if cutex died) in flight.
    #[serde(rename_all = "camelCase")]
    Sending { thread_id: String, since: String },
    /// Native accepted it into `turn_id` (None: native returned no turn id).
    #[serde(rename_all = "camelCase")]
    Accepted {
        thread_id: String,
        turn_id: Option<String>,
        accepted_at: String,
    },
    /// The native request may or may not have been accepted (transport
    /// failure, timeout, or the acceptance could not be recorded).
    #[serde(rename_all = "camelCase")]
    Unknown { thread_id: String, since: String },
}

impl InputDelivery {
    pub fn thread_id(&self) -> &str {
        match self {
            Self::Sending { thread_id, .. }
            | Self::Accepted { thread_id, .. }
            | Self::Unknown { thread_id, .. } => thread_id,
        }
    }
}

/// A queued item whose input already went (or may have gone) to native
/// cannot be edited: `409 queue_input_already_submitted`.
#[derive(Debug)]
pub struct QueueInputAlreadySubmitted;

impl std::fmt::Display for QueueInputAlreadySubmitted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "the queued input was already sent to the native runtime (or its delivery is unresolved); it cannot be edited",
        )
    }
}

impl std::error::Error for QueueInputAlreadySubmitted {}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct SessionInputState {
    queue_revision: u64,
    #[serde(default)]
    admission: super::admission::StoredAdmission,
    #[serde(default)]
    items: Vec<StoredQueueItem>,
    #[serde(default)]
    identities: BTreeMap<String, ClientInputIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pause: Option<UserInputQueuePause>,
    /// AskState `revision` the persisted admission was last derived from by
    /// a writer that may run ahead of a lock-free reader: the AskStore owner
    /// sync (`sync_asks`, the revision it is about to commit) and the queue
    /// listing. A listing computed from an older AskState snapshot must not
    /// replace it (r274: `list_admission` no longer holds the ask lock).
    /// 0 = unknown (older file). Kept outside the admission so it never makes
    /// a projection look changed.
    #[serde(default, skip_serializing_if = "is_zero")]
    admission_asks_revision: u64,
}

fn is_zero(value: &u64) -> bool { *value == 0 }

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UserInputStateStore {
    version: u8,
    #[serde(default)]
    sessions: BTreeMap<String, SessionInputState>,
}

impl Default for UserInputStateStore {
    fn default() -> Self {
        Self {
            version: 1,
            sessions: BTreeMap::new(),
        }
    }
}

#[derive(Debug)]
pub(crate) enum AskSyncWait {
    Open,
    Writer(crate::store::db::WriteBusy),
}

pub struct UserInputRepository {
    root: PathBuf,
    asks_dir: PathBuf,
    host_queue: bool,
    db: std::sync::Arc<crate::store::StoreDb>,
}

/// Optimistic projection attempts before reporting a busy queue.
const LIST_ADMISSION_ATTEMPTS: usize = 3;

/// A queue listing computed outside every store lock; see
/// [`UserInputRepository::list_admission`].
pub(crate) struct PreparedAdmission {
    before: Option<SessionInputState>,
    revision: u64,
    asks_revision: u64,
    bus_version: AdmissionBusVersion,
    bus_reader: Option<rusqlite::Connection>,
    /// `None`: the stored admission is newer than the AskState snapshot.
    projection: Option<(SessionInputState, super::admission::AdmissionSnapshot)>,
}

type AdmissionBusVersion = [Option<u64>; 2];

/// Retry only preparation reads, before taking the authority or AskStore
/// write lock. A commit validation instead defers immediately.
fn retry_admission_read<T>(
    database: &'static str, phase: &'static str, timeout_ms: u128, mut read: impl FnMut() -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    use super::control_timing::{Path, Stage, Trace};
    use crate::store::sqlite_contention;
    let mut timing = Trace::new(Path::AdmissionProjection);
    timing.stage(Stage::StoreRead);
    let started = std::time::Instant::now();
    for attempt in 0..=2 {
        match timing.dispatch_step(phase, &mut read) {
            Ok(value) => { timing.status(200); return Ok(value); }
            Err(error) if attempt < 2 && started.elapsed() < std::time::Duration::from_millis(40)
                && sqlite_contention::describe(&error).is_some() => {
                let jitter = (Utc::now().timestamp_subsec_nanos() % 11) as u64;
                timing.dispatch_step("sqliteRetry", || {
                    std::thread::sleep(std::time::Duration::from_millis(4 * (attempt + 1) + jitter));
                });
            }
            Err(error) => return sqlite_contention::context(Err(error), database, phase, "deferred", timeout_ms),
        }
    }
    unreachable!("last read returns its outcome")
}

/// Prepared outside cross-store locks. Only indexed revision reads are
/// permitted when validating this view inside the admission fence.
pub(crate) struct SchedulerAdmission {
    pub snapshot: super::admission::AdmissionSnapshot,
    asks_revision: u64,
    queue_revision: u64,
    queue_reader: rusqlite::Connection,
    bus_version: AdmissionBusVersion,
    bus_reader: Option<rusqlite::Connection>,
}

/// Read numbered positions without opening a writable repository or projecting
/// ridealongs. Collection and history reads may run before owner-queue import.
pub(crate) fn readonly_admission_positions(
    root: &Path,
    asks: &crate::asks::store::AskState,
    sessions: &std::collections::BTreeSet<&str>,
) -> anyhow::Result<std::collections::HashMap<String, u64>> {
    let mut positions = std::collections::HashMap::new();
    if sessions.is_empty() {
        return Ok(positions);
    }
    sql::read_numbered_sessions(root, sessions, |session, stored| {
        let mut state = admission_projection(stored);
        let numbered = UserInputRepository::sync_numbered(session, &mut state, asks)?;
        positions.extend(numbered.items.into_iter()
            .filter(|item| item.kind == "ask")
            .map(|item| (item.id, item.position)));
        Ok(())
    })?;
    Ok(positions)
}

pub fn user_input_repository() -> anyhow::Result<&'static UserInputRepository> {
    #[cfg(test)]
    if crate::config::instance::is_isolated() {
        return selected_input_repository(runtime_dir()?);
    }
    USER_INPUT_REPOSITORY.get_or_open(
        || Ok(runtime_dir()?.join("management-v2")),
        |root| { let asks = runtime_dir()?.join("asks"); UserInputRepository::open_with_asks(root, asks, true) },
    )
}

// Explicit test selections are thread-local, but workers selecting the same
// instance must share its writer. Leave default HOME pinning untouched.
#[cfg(test)]
fn selected_input_repository(runtime: PathBuf) -> anyhow::Result<&'static UserInputRepository> {
    type Slot = super::process_repository::ProcessRepository<UserInputRepository>;
    static SLOTS: std::sync::Mutex<BTreeMap<PathBuf, &'static Slot>> =
        std::sync::Mutex::new(BTreeMap::new());
    let slot = {
        let mut slots = SLOTS.lock().unwrap_or_else(|error| error.into_inner());
        // The public accessor returns a process-lifetime reference. Allocate
        // one slot per private runtime and release the map before opening it.
        *slots.entry(runtime.clone()).or_insert_with(|| Box::leak(Box::new(Slot::new())))
    };
    slot.get_or_open(
        || Ok(runtime.join("management-v2")),
        |root| UserInputRepository::open_with_asks(root, runtime.join("asks"), true),
    )
}

pub fn parse_user_input_submit_params(value: &Value) -> Result<UserInputSubmitParams, String> {
    parse_submit(value, true)
}

/// Pure wire validation only. Ingress validates paths, ownership and bytes in
/// owner_ingress_media::preflight before it can commit a new receipt.
pub(crate) fn parse_ingress_submit_params(value: &Value) -> Result<UserInputSubmitParams, String> {
    parse_submit(value, false)
}

fn parse_submit(value: &Value, inspect_files: bool) -> Result<UserInputSubmitParams, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "cutex/userInput/submit params must be an object".to_string())?;
    let allowed = [
        "clientUserMessageId",
        "origin",
        "strategy",
        "input",
        "expectedTurnId",
        "joinDelegation",
        "interruptSend",
    ];
    if object.keys().any(|key| !allowed.contains(&key.as_str()))
        || !["clientUserMessageId", "origin", "strategy", "input"]
            .iter()
            .all(|key| object.contains_key(*key))
    {
        return Err("cutex/userInput/submit params contain missing or unknown fields".to_string());
    }
    let client_user_message_id = object
        .get("clientUserMessageId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| "clientUserMessageId must be a non-empty string".to_string())?
        .to_string();
    let origin: UserInputOrigin = serde_json::from_value(
        object
            .get("origin")
            .cloned()
            .ok_or_else(|| "origin is required".to_string())?,
    )
    .map_err(|error| format!("invalid origin: {error}"))?;
    let origin_object = object
        .get("origin")
        .and_then(Value::as_object)
        .ok_or_else(|| "origin must be an object".to_string())?;
    if origin_object.len() != 2
        || !origin_object.contains_key("kind")
        || !origin_object.contains_key("clientId")
        || origin.client_id.is_empty()
    {
        return Err("origin requires exactly non-empty kind and clientId".to_string());
    }
    let strategy: UserInputStrategy = serde_json::from_value(
        object
            .get("strategy")
            .cloned()
            .ok_or_else(|| "strategy is required".to_string())?,
    )
    .map_err(|error| format!("invalid strategy: {error}"))?;
    let mut input = object
        .get("input")
        .and_then(Value::as_array)
        .filter(|input| !input.is_empty())
        .ok_or_else(|| "input must be a non-empty array".to_string())?
        .clone();
    for item in &input {
        validate_input_fields(item, inspect_files)?;
    }
    if inspect_files { record_image_dimensions(&mut input); }
    let expected_turn_id = match object.get("expectedTurnId") {
        None | Some(Value::Null) => None,
        Some(Value::String(value)) if !value.is_empty() => Some(value.clone()),
        Some(_) => {
            return Err("expectedTurnId must be a non-empty string or null".to_string());
        }
    };
    let join_delegation = object.get("joinDelegation").map(parse_owner_join).transpose()?;
    let interrupt_send = object.get("interruptSend")
        .map(|value| super::input_interrupt_send::InterruptSendMany::parse(value, true).map_err(|e|e.message))
        .transpose()?;
    if let Some(batch) = &interrupt_send {
        if strategy != UserInputStrategy::Interrupt || join_delegation.is_some()
            || batch.input_ids.len() >= super::input_ledger::MAX_BATCH_ITEMS
            || client_user_message_id.len() > 256
            || batch.input_ids.contains(&client_user_message_id)
            || expected_turn_id.as_ref().is_some_and(|turn| turn != &batch.expected_turn_id) {
            return Err("interruptSend requires strategy interrupt, at most 99 other inputs and the same expected turn".into());
        }
    }
    if join_delegation.is_some() && strategy != UserInputStrategy::Auto {
        return Err("joinDelegation requires strategy auto".into());
    }
    if let (Some(join), Some(expected)) = (&join_delegation, &expected_turn_id) {
        if &join.expected_turn_id != expected { return Err("joinDelegation expectedTurnId differs".into()); }
    }
    Ok(UserInputSubmitParams {
        interrupt_send,
        join_delegation,
        client_user_message_id,
        origin,
        strategy,
        input,
        expected_turn_id,
    })
}

pub fn validate_user_input(value: &Value) -> Result<(), String> {
    validate_input_fields(value, true)
}

fn validate_input_fields(value: &Value, inspect_files: bool) -> Result<(), String> {
    let object = value
        .as_object()
        .ok_or_else(|| "each input item must be an object".to_string())?;
    let input_type = object
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| "each input item requires a string type".to_string())?;
    let required_string = |key: &str| {
        object
            .get(key)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(|_| ())
            .ok_or_else(|| format!("{input_type} input requires non-empty {key}"))
    };
    match input_type {
        "text" => {
            if object.get("text").and_then(Value::as_str).is_none() {
                return Err("text input requires string text".to_string());
            }
            if object
                .get("text_elements")
                .is_some_and(|elements| !elements.is_array())
            {
                return Err("text_elements must be an array when present".to_string());
            }
        }
        "image" => required_string("url")?,
        "localImage" => {
            required_string("path")?;
            if inspect_files {
                let _shares = super::host_files::owner_share_scope(); // r290 P10 (B4/A8): owner images on \\wsl$ / configured shares
                crate::artifacts::paths::validate_local_path(std::path::Path::new(object["path"].as_str().unwrap())).map_err(|_|"unsafe local image path".to_string())?;
            }
        }
        "skill" | "mention" => {
            required_string("name")?;
            required_string("path")?;
            if inspect_files {
                crate::artifacts::paths::validate_local_path(std::path::Path::new(object["path"].as_str().unwrap())).map_err(|_|"unsafe local input path".to_string())?;
            }
        }
        _ => return Err(format!("unsupported native UserInput type: {input_type}")),
    }
    if matches!(input_type, "image" | "localImage")
        && object
            .get("detail")
            .is_some_and(|detail| !detail.is_null() && !detail.is_string())
    {
        return Err("image detail must be a string or null".to_string());
    }
    Ok(())
}

/// Presentation metadata is captured at admission, while the file is available.
/// Missing/unreadable/unsupported images must not reject an otherwise valid send.
fn record_image_dimensions(input: &mut [Value]) {
    for item in input {
        if item["type"] != "localImage" { continue; }
        if item["width"].as_u64().is_some_and(|n| n > 0)
            && item["height"].as_u64().is_some_and(|n| n > 0) { continue; }
        let dimensions = item["path"].as_str()
            .filter(|path| !super::owner_ingress::inspected_image(path))
            .and_then(|path| super::image_dimensions::from_path(Path::new(path)));
        if let Some((width, height)) = dimensions {
            item["width"] = width.into();
            item["height"] = height.into();
        }
    }
}

impl UserInputRepository {
    pub(crate) fn ask_queue_path(root: &Path) -> PathBuf {
        root.join(sql::DATABASE_FILE)
    }

    /// StoreDb can reuse an existing Arc by pathname. Check a fresh connection
    /// under the caller's directory watch before trusting that pooled writer.
    pub(crate) fn verify_ask_queue(&self, path: &Path) -> anyhow::Result<()> {
        anyhow::ensure!(self.db.path() == path, "wrong owner queue path");
        let db = super::hot_store::read_connection(path)?;
        let id: String = db.query_row(
            "SELECT instance_id FROM store_instance WHERE singleton=1", [], |row| row.get(0),
        )?;
        anyhow::ensure!(id == self.db.instance_id(), "owner queue instance changed");
        Ok(())
    }

    pub fn open(root: impl Into<PathBuf>) -> anyhow::Result<Self> {
        let root = root.into();
        let asks = root.join("asks");
        Self::open_with_asks(root, asks, false)
    }

    pub(crate) fn open_with_asks(root: PathBuf, asks_dir: PathBuf, host_queue: bool) -> anyhow::Result<Self> {
        fs::create_dir_all(&root)?;
        secure_directory(&root)?;
        Ok(Self {
            db: sql::open(&root)?,
            root,
            asks_dir,
            host_queue,
        })
    }

    /// Offline kit summary after `open` committed the complete import. Never
    /// materializes business rows or performs admission/runtime work.
    pub fn migration_report(&self) -> anyhow::Result<Value> {
        self.db.read(|tx| {
            let mut report = sql::migration_report(tx.sql())?;
            let head = tx.head(crate::store::spec("user-input"))?;
            report["path"] = serde_json::json!(self.db.path().display().to_string());
            report["epoch"] = serde_json::json!(head.epoch.0.to_string());
            report["revision"] = serde_json::json!(head.seq);
            Ok(report)
        })
    }

    pub fn register_identity(
        &self,
        cutex_session_id: &str,
        params: &UserInputSubmitParams,
    ) -> anyhow::Result<ClientIdentityDecision> {
        self.register_identity_with_provenance(cutex_session_id, params, || Ok(None))
    }

    pub(crate) fn register_identity_with_provenance(
        &self,
        cutex_session_id: &str,
        params: &UserInputSubmitParams,
        source: impl Fn() -> anyhow::Result<Option<crate::personal_assistants::owner_instruction::IngressProof>>,
    ) -> anyhow::Result<ClientIdentityDecision> {
        self.register_identity_and_images(cutex_session_id,params,false,source)
    }

    pub(crate) fn register_identity_and_images(
        &self,cutex_session_id:&str,params:&UserInputSubmitParams,owner_image_source:bool,
        source:impl Fn()->anyhow::Result<Option<crate::personal_assistants::owner_instruction::IngressProof>>
    )->anyhow::Result<ClientIdentityDecision>{
        let identity_sha256 = input_identity_sha256(params)?;
        self.mutate_with_dependency(cutex_session_id, &[params.client_user_message_id.as_str()], false, |store| {
            let state = store
                .sessions
                .entry(cutex_session_id.to_string())
                .or_default();
            match state.identities.get(&params.client_user_message_id) {
                Some(identity) if identity.canonical_sha256 == identity_sha256 => {
                    Ok(ClientIdentityDecision::Existing)
                }
                Some(_) => Ok(ClientIdentityDecision::Conflict),
                None => {
                    let (owner_instruction_token,owner_instruction_owner) = source()?
                        .map(crate::personal_assistants::owner_instruction::IngressProof::into_parts).unzip();
                    state.identities.insert(
                        params.client_user_message_id.clone(),
                        ClientInputIdentity {
                            canonical_sha256: identity_sha256.clone(),
                            first_seen_at: Utc::now().to_rfc3339(),
                            delivery: None,
                            stop_steer: None,
                            owner_instruction_token,
                            owner_instruction_owner,
                            owner_image_source,
                            owner_image_merge: None,
                        },
                    );
                    Ok(ClientIdentityDecision::New)
                }
            }
        })
    }

    pub fn enqueue(
        &self,
        cutex_session_id: &str,
        thread_id: &str,
        management_request_id: &str,
        params: &UserInputSubmitParams,
    ) -> anyhow::Result<QueueEnqueueDecision> {
        self.enqueue_inspecting(cutex_session_id, thread_id, management_request_id, params, EnqueueMode::Ordinary)
    }

    pub fn enqueue_from_submit(
        &self,
        cutex_session_id: &str,
        thread_id: &str,
        management_request_id: &str,
        params: &UserInputSubmitParams,
    ) -> anyhow::Result<QueueEnqueueDecision> {
        self.enqueue_inspecting(cutex_session_id, thread_id, management_request_id, params, EnqueueMode::Submit)
    }

    pub fn enqueue_unread_steer_after_stop(
        &self, session: &str, thread: &str, request: &str, params: &UserInputSubmitParams,
        expected: &InputDelivery,
    ) -> anyhow::Result<QueueEnqueueDecision> {
        anyhow::ensure!(matches!(expected, InputDelivery::Accepted { thread_id, turn_id: Some(_), .. }
            if thread_id == thread), "Stop recovery requires an accepted steer on the stopped thread");
        self.enqueue_inspecting(session, thread, request, params, EnqueueMode::UnreadSteer(expected))
    }

    /// Transfer an interrupted owner input to the queue and replace its
    /// exact prior delivery in the same commit. No stale plan, failed
    /// comparison or storage error can erase the previous delivery first.
    pub fn enqueue_after_interrupt(
        &self, session: &str, thread: &str, request: &str, params: &UserInputSubmitParams,
        expected: Option<&InputDelivery>, unproven_turn: Option<&str>,
    ) -> anyhow::Result<QueueEnqueueDecision> {
        if let Some(delivery) = expected {
            anyhow::ensure!(matches!(delivery, InputDelivery::Accepted { thread_id, turn_id: Some(_), .. }
                if thread_id == thread), "interrupt hand-off requires an accepted steer on this thread");
        }
        // A non-native turn ID makes the flush check history before
        // sending an input whose original turn may have consumed it.
        let check = unproven_turn.map(|turn| InputDelivery::Accepted {
            thread_id: thread.into(), turn_id: Some(format!("interruptSend:{turn}")),
            accepted_at: Utc::now().to_rfc3339(),
        });
        self.enqueue_inspecting(session, thread, request, params, EnqueueMode::Interrupted {
            expected, history_check: check.as_ref(),
        })
    }

    // Plan the interrupt's position and pause bypass in the same commit as
    // its queue row and C-010 history check. A later manual move must reject
    // any delivery, including the history check we just installed ourselves.
    fn prioritize_interrupt(
        session: &str, state: &mut SessionInputState, asks: &crate::asks::store::AskState,
        position: usize, existing: bool,
    ) -> anyhow::Result<UserInputQueueItem> {
        let mut item = state.items[position].item.clone();
        let changed = !item.bypass_pause;
        state.items[position].item.bypass_pause = true;
        item.bypass_pause = true;
        item.position = position as u64;
        Self::sync_numbered(session, state, asks)?;
        // Preserve the normal barriers for *other* native deliveries and
        // numbered delegations. A blocked move leaves the input in place.
        if position > 0 && !state.items[..position].iter().any(|prior| {
            state.identities.get(&prior.item.client_user_message_id).is_some_and(|id| id.delivery.is_some())
        }) {
            let before = super::admission::AdmissionRef::owner(state.items[0].item.queue_id.clone());
            match state.admission.move_owner(&item.queue_id, Some(&before), false) {
                Ok(true) => {
                    state.items[..=position].rotate_right(1);
                    item.position = 0;
                }
                Ok(false) => {}
                Err(error) if matches!(error.downcast_ref::<QueueMoveError>(), Some(QueueMoveError::PassingNotAllowed)) => {}
                Err(error) => return Err(error),
            }
        }
        if existing && (changed || item.position != position as u64) {
            state.queue_revision = next_revision(state.queue_revision)?;
        }
        Ok(item)
    }

    fn enqueue_inspecting(
        &self,
        cutex_session_id: &str,
        thread_id: &str,
        management_request_id: &str,
        params: &UserInputSubmitParams,
        mode: EnqueueMode<'_>,
    ) -> anyhow::Result<QueueEnqueueDecision> {
        super::input_disposal::check(cutex_session_id,[params.client_user_message_id.as_str()])?;
        let mut recorded_input = params.input.clone();
        record_image_dimensions(&mut recorded_input);
        self.enqueue_inner(cutex_session_id, thread_id, management_request_id, params, mode, recorded_input)
    }

    /// Stop already validated the paths and attempted every optional header.
    /// A missing dimension is a completed negative result, not a reason to
    /// re-open an unavailable image during the transfer.
    pub(super) fn enqueue_stop_input(
        &self, session: &str, thread: &str, request: &str, params: &UserInputSubmitParams,
    ) -> anyhow::Result<QueueEnqueueDecision> {
        super::input_disposal::check(session, [params.client_user_message_id.as_str()])?;
        self.enqueue_inner(session, thread, request, params, EnqueueMode::Ordinary, params.input.clone())
    }

    fn enqueue_inner(
        &self,
        cutex_session_id: &str,
        thread_id: &str,
        management_request_id: &str,
        params: &UserInputSubmitParams,
        mode: EnqueueMode<'_>,
        recorded_input: Vec<Value>,
    ) -> anyhow::Result<QueueEnqueueDecision> {
        let identity_sha256 = input_identity_sha256(params)?;
        self.enqueue_prepared(cutex_session_id, &params.client_user_message_id, |state, asks| {
            if let Some(identity) = state.identities.get(&params.client_user_message_id) {
                if identity.canonical_sha256 != identity_sha256 {
                    return Ok(QueueEnqueueDecision::ClientMessageConflict);
                }
            } else {
                state.identities.insert(
                    params.client_user_message_id.clone(),
                    ClientInputIdentity {
                        canonical_sha256: identity_sha256.clone(),
                        first_seen_at: Utc::now().to_rfc3339(),
                        delivery: None,
                        stop_steer: None,
                        owner_instruction_token: None,
                        owner_instruction_owner: None, owner_image_source:false, owner_image_merge: None,
                    },
                );
            }
            if let EnqueueMode::Interrupted { expected, history_check } = mode {
                // Planning runs outside the ask and queue write locks.
                // A stale plan is not an authorization for a later attempt.
                super::owner_interrupt_ingress::check_sender(cutex_session_id)?;
                let identity = state.identities.get_mut(&params.client_user_message_id).expect("registered above");
                if identity.delivery.as_ref() != expected {
                    return Err(QueueInputAlreadySubmitted.into());
                }
                identity.delivery = history_check.cloned();
                identity.stop_steer = None;
            }
            if let EnqueueMode::UnreadSteer(expected) = mode {
                let identity = state.identities.get_mut(&params.client_user_message_id).expect("registered above");
                if identity.delivery.as_ref() != Some(expected) {
                    return Err(QueueInputAlreadySubmitted.into());
                }
                identity.delivery = None;
                identity.stop_steer = None;
                if state.pause.is_none() {
                    state.pause = Some(UserInputQueuePause {
                        paused_at: Utc::now().to_rfc3339(),
                        reason: super::queue_pause::REASON_INTERRUPTED.into(),
                        turn_id: match expected { InputDelivery::Accepted { turn_id, .. } => turn_id.clone(), _ => None },
                    });
                    state.queue_revision = next_revision(state.queue_revision)?;
                }
            }
            if let Some((position, existing)) = state
                .items
                .iter()
                .enumerate()
                .find(|(_, stored)| stored.item.client_user_message_id == params.client_user_message_id)
            {
                if matches!(mode, EnqueueMode::Interrupted { .. }) {
                    return Self::prioritize_interrupt(cutex_session_id, state, asks, position, true)
                        .map(QueueEnqueueDecision::Deduplicated);
                }
                let mut item = existing.item.clone();
                item.position = position as u64;
                return Ok(QueueEnqueueDecision::Deduplicated(item));
            }
            // Register existing numbered entries before adding this one. The
            // enqueue decision does not use unnumbered Bus deliveries.
            Self::sync_numbered(cutex_session_id, state, asks)?;
            state.queue_revision = next_revision(state.queue_revision)?;
            let now = Utc::now().to_rfc3339();
            let bypass_pause = matches!(mode, EnqueueMode::Submit) && params.strategy == UserInputStrategy::Auto
                && state.pause.as_ref().is_some_and(|pause| {
                    pause.reason == super::queue_pause::REASON_INTERRUPTED
                        && state.identities.get(&params.client_user_message_id)
                            .and_then(|identity| crate::asks::parse_time(&identity.first_seen_at))
                            .zip(crate::asks::parse_time(&pause.paused_at))
                            .is_some_and(|(received, stopped)| received > stopped)
                });
            let item = UserInputQueueItem {
                queue_id: Uuid::new_v4().to_string(),
                client_user_message_id: params.client_user_message_id.clone(),
                origin: params.origin.clone(),
                input: recorded_input.clone(),
                position: state.items.len() as u64,
                revision: 1,
                state: "queued".to_string(),
                created_at: now.clone(),
                updated_at: now,
                bypass_pause,
                delivery: None,
            };
            state.items.push(StoredQueueItem {
                permanent_failure: false,
                retry: None,
                admission:None,
                management_request_id: management_request_id.to_string(),
                thread_id: thread_id.to_string(),
                item: item.clone(),
            });
            if matches!(mode, EnqueueMode::Interrupted { .. }) {
                return Self::prioritize_interrupt(cutex_session_id, state, asks, item.position as usize, false)
                    .map(QueueEnqueueDecision::Queued);
            }
            Self::sync_numbered(cutex_session_id, state, asks)?;
            if params.strategy != UserInputStrategy::Queue {
                // Preserve earlier owner inputs. Place this send before the
                // first unstarted delegation after the last earlier owner.
                let last_owner = state.admission.snapshot.items.iter()
                    .rposition(|row| row.kind == "owner" && row.id != item.queue_id);
                let before = state.admission.snapshot.items.iter().enumerate()
                    .filter(|(index, _)| last_owner.is_none_or(|last| *index > last))
                    .find(|(_, row)| row.kind == "ask" && asks.asks.get(&row.id)
                        .is_some_and(|ask| ask.execution == crate::asks::model::ExecutionState::Queued && ask.attempts.is_empty()))
                    .map(|(_, row)| super::admission::AdmissionRef::ask(row.id.clone()));
                if let Some(before) = before {
                    state.admission.move_owner(&item.queue_id, Some(&before), true)?;
                }
            }
            Ok(QueueEnqueueDecision::Queued(item))
        })
    }

    /// The recorded native delivery of `client_user_message_id`, if any.
    pub fn delivery(
        &self,
        cutex_session_id: &str,
        client_user_message_id: &str,
    ) -> anyhow::Result<Option<InputDelivery>> {
        self.db.read(|tx| Ok(sql::identity(tx.sql(), cutex_session_id, client_user_message_id)?.and_then(|identity| identity.delivery)))
    }

    /// Stop and offline handoff can persist a queue item before retiring
    /// its source. Inspect both kinds of evidence in one read snapshot.
    pub fn ingress_evidence(
        &self, session: &str, id: &str,
    ) -> anyhow::Result<(bool, Option<InputDelivery>)> {
        self.db.read(|tx| {
            let queued = tx.sql().query_row(
                "SELECT EXISTS(SELECT 1 FROM owner_inputs WHERE session=?1 AND client_id=?2)",
                [session, id], |row| row.get(0),
            )?;
            let delivery = sql::identity(tx.sql(), session, id)?.and_then(|identity| identity.delivery);
            Ok((queued, delivery))
        })
    }

    pub(crate) fn owner_instruction_delivery(
        &self, session: &str, input: &str,
    ) -> anyhow::Result<Option<OwnerInstructionDelivery>> {
        self.db.read(|tx| Ok(sql::identity(tx.sql(),session,input)?.map(|identity|OwnerInstructionDelivery {
            canonical_sha256:identity.canonical_sha256,
            delivery:identity.delivery,
            owner_instruction_token:identity.owner_instruction_token,
            owner_authenticated:identity.owner_instruction_owner,owner_image_source:identity.owner_image_source,
            owner_image_merge: identity.owner_image_merge,
        })))
    }

    /// Compare-and-set of the native delivery in one locked read-modify-write:
    /// `Ok(false)` (nothing written) when the current delivery is not
    /// `expected`. Reserving a send is `expected: None, new: Some(Sending)`,
    /// so of two concurrent senders only one gets `true`. Errors when the
    /// identity is not registered (a delivery is only ever recorded for an
    /// input whose identity was registered first).
    pub fn set_delivery(
        &self,
        cutex_session_id: &str,
        client_user_message_id: &str,
        expected: Option<&InputDelivery>,
        new: Option<InputDelivery>,
    ) -> anyhow::Result<bool> {
        self.set_delivery_inner(cutex_session_id, client_user_message_id, expected, new, None, None)
    }

    /// End the reservation and exclude the failed item from admission in the
    /// same write, so clearing `sending` cannot expose it to another flush.
    pub fn fail_queued_delivery(&self, session: &str, id: &str, expected: &InputDelivery, deterministic: bool) -> anyhow::Result<bool> {
        self.set_delivery_inner(session, id, Some(expected), None, None, Some(deterministic))
    }

    pub(crate) fn rearm_failed_input(&self, session: &str, message: &str) -> anyhow::Result<()> {
        self.mutate_session(session, &[], true, |store| {
            if let Some(state) = store.sessions.get_mut(session) {
                if let Some(stored) = state.items.iter_mut().find(|item|
                    item.permanent_failure && item.item.client_user_message_id == message) {
                    stored.permanent_failure = false;
                    stored.retry = None;
                    state.queue_revision = next_revision(state.queue_revision)?;
                }
            }
            Ok(())
        })
    }

    /// Reserve an identity after a fresh owner gate check under the session lane.
    /// The ordinary queue mutations handle retention; a reservation needs only
    /// the target identity and may defer when the writer is busy.
    pub fn try_reserve_delivery(
        &self,
        session: &str,
        id: &str,
        expected: Option<&InputDelivery>,
        sending: InputDelivery,
    ) -> anyhow::Result<Option<bool>> {
        self.reserve_delivery(session, id, expected, sending, false)
    }

    pub fn reserve_submit(&self, command: &UserInputSubmitCommand, sending: InputDelivery)
        -> anyhow::Result<Option<bool>>
    {
        let background = super::owner_ingress::is_background_head(command)
            && !super::control_timing::admission::under_authority();
        self.reserve_delivery(&command.cutex_session_id, &command.params.client_user_message_id,
            None, sending, background)
    }

    fn reserve_delivery(&self, session: &str, id: &str, expected: Option<&InputDelivery>,
        sending: InputDelivery, background: bool,
    ) -> anyhow::Result<Option<bool>> {
        use super::control_timing::admission::{Phase, Reason};
        use crate::store::db::WriteBusy;
        let _reservation = Phase::DeliveryReservation.start();
        let mut transaction = None;
        // One lease request only. External SQLite contention stays fail-fast.
        let budget = std::time::Duration::from_millis(if background { 20 } else { 0 });
        let queue = background.then(|| Phase::DeliveryWriterQueue.start());
        let result = self.db.write_reservation(budget, || drop(queue), |tx| {
            transaction = Some(Phase::DeliveryTransaction.start());
            let (before, revision) = sql::selected(tx.sql(), session, &[id], false)?;
            let mut state = before.clone().context("the user input has no registered clientUserMessageId")?;
            let identity = state.identities.get_mut(id).context("the user input has no registered clientUserMessageId")?;
            if identity.delivery.as_ref() != expected {
                return Ok(false);
            }
            identity.delivery = Some(sending);
            identity.stop_steer = None;
            sql::apply(tx, session, revision, before.as_ref(), Some(&state))
        });
        drop(transaction);
        match &result {
            Ok(Ok(true)) => Reason::Reserved,
            Ok(Ok(false)) => Reason::DeliveryChanged,
            Ok(Err(WriteBusy::LocalWriter)) => {
                if background { Reason::DeliveryLeaseTimeout.count(); }
                Reason::WriterBusy.count();
                Reason::DeliveryWriterBusy
            }
            Ok(Err(WriteBusy::Sqlite)) => {
                Reason::SqliteBusy.count();
                Reason::DeliverySqliteBusy
            }
            Err(_) => Reason::ReservationError,
        }.count();
        let result = result?.ok();
        if result == Some(true) { super::admission::changed(session); }
        Ok(result)
    }

    pub fn accept_steer(
        &self,
        session: &str,
        params: &UserInputSubmitParams,
        expected: &InputDelivery,
        accepted: InputDelivery,
    ) -> anyhow::Result<bool> {
        self.set_delivery_inner(session, &params.client_user_message_id, Some(expected), Some(accepted),
            Some(super::input_ledger_settle::owner_submit_payload(params)), None)
    }

    fn set_delivery_inner(
        &self,
        cutex_session_id: &str,
        client_user_message_id: &str,
        expected: Option<&InputDelivery>,
        new: Option<InputDelivery>,
        stop_steer: Option<Value>,
        queue_failure: Option<bool>,
    ) -> anyhow::Result<bool> {
        self.mutate_session(cutex_session_id, &[client_user_message_id], queue_failure.is_some(), |store| {
            let state = store.sessions.get_mut(cutex_session_id)
                .context("the user input has no registered clientUserMessageId")?;
            let identity = state.identities.get_mut(client_user_message_id)
                .context("the user input has no registered clientUserMessageId")?;
            if identity.delivery.as_ref() != expected {
                return Ok(false);
            }
            identity.delivery = new;
            identity.stop_steer = stop_steer;
            if let Some(deterministic) = queue_failure {
                if let Some(stored) = state.items.iter_mut().find(|item| item.item.client_user_message_id == client_user_message_id) {
                    let failures = stored.retry.as_ref().map_or(0, |retry| retry.failures);
                    stored.retry = QUEUE_RETRY_DELAYS.get(failures).filter(|_| !deterministic).map(|seconds| QueueRetry {
                        failures: failures + 1,
                        not_before: Utc::now() + chrono::Duration::seconds(*seconds),
                    });
                    stored.permanent_failure = stored.retry.is_none();
                    state.admission.park_owner(&stored.item.queue_id)?;
                    state.queue_revision = next_revision(state.queue_revision)?;
                }
            }
            Ok(true)
        })
    }

    pub fn stopped_turn_steers(&self, session: &str, thread: &str, turn: &str) -> anyhow::Result<Vec<StopSteerCandidate>> {
        self.db.read(|tx| sql::stopped_turn_steers(tx.sql(), session, thread, turn))
    }

    pub(crate) fn source_admission(&self,session:&str,id:&str)->anyhow::Result<Option<super::input_ledger_owner::SourceAdmission>> {
        self.read_session(session,&[],true,|store|Ok(store.sessions.get(session).and_then(|state|
            state.items.iter().find(|stored|stored.item.client_user_message_id==id).and_then(|stored|stored.admission.clone()))))
    }
    pub(crate) fn remember_admission(&self,session:&str,id:&str,facts:&super::input_ledger_owner::SourceAdmission)->anyhow::Result<()> {
        let present=self.read_session(session,&[],true,|store|Ok(store.sessions.get(session).is_some_and(|state|
            state.items.iter().any(|stored|stored.item.client_user_message_id==id&&stored.admission.as_ref()!=Some(facts)))))?;
        if !present{return Ok(());}
        self.mutate_session(session,&[],true,|store| {
            if let Some(item)=store.sessions.get_mut(session).and_then(|state|state.items.iter_mut().find(|stored|stored.item.client_user_message_id==id)) {item.admission=Some(facts.clone());}
            Ok(())
        })
    }

    pub fn list(&self, cutex_session_id: &str) -> anyhow::Result<(u64, Vec<UserInputQueueItem>)> {
        self.read_session(cutex_session_id, &[], true, |store| {
            let Some(state) = store.sessions.get(cutex_session_id) else {
                return Ok((0, Vec::new()));
            };
            Ok((state.queue_revision, positioned_items(state)))
        })
    }

    pub fn ask_store(&self) -> crate::asks::store::AskStore {
        crate::asks::store::AskStore::with_queue(self.asks_dir.clone(), self.root.clone(), self.host_queue)
    }

    /// Unobserved offline sessions need no background bus scan. Owner queues
    /// and online runtimes still require admission changes without a UI client.
    pub fn needs_admission_poll(&self) -> anyhow::Result<bool> {
        self.ask_store().online_or_queued(|| self.db.read(|tx| sql::has_queue(tx.sql())))
    }

    /// Sessions with at least one queued owner input (cached store read).
    pub fn sessions_with_queued_items(&self) -> anyhow::Result<Vec<String>> {
        self.db.read(|tx| sql::queued_sessions(tx.sql()))
    }

    pub fn owner_may_start(&self, session: &str, queue_id: Option<&str>) -> anyhow::Result<bool> {
        Ok(self.owner_start(session, queue_id)? == OwnerStart::Ready)
    }

    /// Like `owner_may_start`, but tells an unavailable snapshot (`Deferred`:
    /// nothing decided, a retry is scheduled) apart from a real block (lease,
    /// pause, ride-alongs or an owner item ahead).
    pub fn owner_start(&self, session: &str, queue_id: Option<&str>) -> anyhow::Result<OwnerStart> {
        Ok(self.owner_start_with_reason(session, queue_id)?.0)
    }

    /// [`Self::owner_start`] plus, for `Blocked`, the input ledger's waiting
    /// reason (054 §2.4: `rideAlongAhead` / `eventLease` / … apart from a
    /// real Ask `delegationLease`; ledger only, the wire keeps
    /// `queuedReason: delegationLease`).
    pub fn owner_start_with_reason(&self, session: &str, queue_id: Option<&str>) -> anyhow::Result<(OwnerStart, &'static str)> {
        self.owner_send_start_with_reason(session, queue_id, false)
    }

    /// An ordinary send may pass a delegation that has never started. Explicit
    /// queueing and queued-item flushes retain their recorded admission order.
    pub fn owner_send_start_with_reason(&self, session: &str, queue_id: Option<&str>, ordinary_send: bool) -> anyhow::Result<(OwnerStart, &'static str)> {
        let mut reason = "delegationLease";
        Ok(match self.owner_may_start_admission(session, queue_id, ordinary_send, &mut reason)? {
            crate::asks::pause_admission::Admission::Ready(true) => (OwnerStart::Ready, reason),
            crate::asks::pause_admission::Admission::Ready(false) => (OwnerStart::Blocked, reason),
            crate::asks::pause_admission::Admission::Deferred => {
                super::admission::retry_later(session);
                (OwnerStart::Deferred, reason)
            }
        })
    }

    fn owner_may_start_admission(&self, session: &str, queue_id: Option<&str>, ordinary_send: bool, reason: &mut &'static str) -> anyhow::Result<crate::asks::pause_admission::Admission<bool>> {
        // Owner decision 1 (input ledger switch): the idle agent takes the
        // owner's message before ride-alongs that are already eligible.
        // Read before projection (the switch may read config.json).
        // Once the held worker has the lane, it must not wait for the
        // ride-along whose independent admission is waiting on this claim.
        let owner_first = super::admission::owner_first(session) || super::owner_held::has_claim(session)?;
        use crate::asks::pause_admission::{owner_start_recheck, owner_start_view, Admission};
        let store = self.ask_store();
        let Some(initial) = owner_start_view(&store, session)? else {
            return Ok(Admission::Deferred);
        };
        let mut admission = if owner_first {
            self.numbered_admission_with_state(session, &initial)?
        } else {
            self.admission_with_state(session, &initial)?
        };
        // Bus and owner queue reads above can take time. Revalidate the
        // target lease, stop and pause on a fresh snapshot for the predicate.
        let Some(current) = owner_start_recheck(&store, session, &admission)? else {
            return Ok(Admission::Deferred);
        };
        let state = current.as_ref();
        if ordinary_send && queue_id.is_none() {
            // Never started: no attempt, or only attempts the runtime refused
            // before anything ran (a stalled idle head is refused this way).
            admission.items.retain(|item| item.kind != "ask" || !state.asks.get(&item.id)
                .is_some_and(|ask| ask.execution == crate::asks::model::ExecutionState::Queued
                    && ask.attempts.iter().all(|attempt| attempt.state == crate::asks::model::AttemptState::Refused)));
        }
        // A reported, bypassed idle delivery stall no longer goes first.
        admission.next_step.retain(|item| !super::delivery_stall::bypassed(session, &item.id));
        if super::admission::owner_priority(session) || owner_first {
            admission.next_step.clear();
        } else {
            admission.next_step.retain(|item| !crate::member_requests::is_director_wake_id(&item.id));
            let waiting = !state.leases.contains_key(session)
                && admission.next_step.iter().any(|item| item.eligible);
            if super::admission_wait::waiting(session, waiting) { admission.next_step.clear(); }
        }
        let may = crate::asks::scheduler::owner_may_flush(state, session, &admission, queue_id);
        if !may {
            *reason = if queue_id.is_some() && crate::asks::control::stop_held(state, session) {
                "paused"
            } else {
                owner_block_reason(state, session, &admission)
            };
        }
        Ok(Admission::Ready(may))
    }

    /// `cutex/userInput/queue/list`: the fresh projection when the host
    /// authority fence is free, else the last committed projection (`false`
    /// = not fresh). A busy fence never fails a read (`owner-admission-busy-v1`);
    /// the fresh projection follows as soon as the admission worker syncs it.
    pub fn list_admission_or_committed(&self, session: &str) -> anyhow::Result<(u64, Vec<UserInputQueueItem>, Option<UserInputQueuePause>, super::admission::AdmissionSnapshot, bool)> {
        match self.list_admission(session) {
            Ok((revision, items, pause, admission)) => Ok((revision, items, pause, admission, true)),
            Err(error) if crate::asks::pause_admission::is_deferred(&error) => {
                super::admission::retry_later(session);
                let (revision, items, pause, admission) = self.list_admission_committed(session)?;
                Ok((revision, items, pause, admission, false))
            }
            Err(error) => Err(error),
        }
    }

    /// The last committed queue and admission projection of `session`, read
    /// under the user-input store lock only: no authority fence, no AskStore.
    /// The stored snapshot has no idle delivery stall view; it is added here
    /// as on every other Management read (`delivery_stall::project`).
    pub fn list_admission_committed(&self, session: &str) -> anyhow::Result<(u64, Vec<UserInputQueueItem>, Option<UserInputQueuePause>, super::admission::AdmissionSnapshot)> {
        let (revision, items, pause, mut admission) = self.read_session(session, &[], true, |store| {
            let prior = store.sessions.get(session);
            let projection = admission_projection(prior);
            Ok((projection.queue_revision, prior.map(positioned_items).unwrap_or_default(), projection.pause, projection.admission.snapshot))
        })?;
        super::delivery_stall::project(session, &mut admission.next_step);
        Ok((revision, items, pause, admission))
    }

    /// The admission projection (queue, numbered items, ride-alongs) of
    /// `session`, synchronized into the user-input store.
    ///
    /// r274 decision 1 (051: nothing slow under the host authority fence):
    /// computed WITHOUT the fence. It is a read model over one consistent
    /// AskState read (`inspect`) and the user-input store lock; nothing in it
    /// reads the roster or decides a delivery. Every decision that needs the
    /// roster-consistent pause state takes the fence itself (`owner_start`,
    /// the C-010 `sending` reservation). It used to run under a try of the
    /// fence (11-22 ms per recompute on the `cutex-admission` thread), which
    /// made the owner route's one-shot try fail (`hostBusy`).
    ///
    /// 051 (r274 fix): not under the ask lock either. One consistent AskState
    /// snapshot (`AskStore::shared`, a short shared lock) is taken first; the
    /// projection (bus reads, config) is computed with no store lock held;
    /// only the compare-and-write of this session's admission takes the
    /// user-input store lock. The write is refused, and the listing retried
    /// from a fresh snapshot, when the session's queue state changed meanwhile
    /// or the stored admission was derived from a newer AskState
    /// (`admission_asks_revision`), so a stale snapshot never replaces a newer
    /// projection. After [`LIST_ADMISSION_ATTEMPTS`] refusals callers can
    /// return the last committed view and schedule an asynchronous refresh.
    pub fn list_admission(&self, session: &str) -> anyhow::Result<(u64, Vec<UserInputQueueItem>, Option<UserInputQueuePause>, super::admission::AdmissionSnapshot)> {
        for _ in 0..LIST_ADMISSION_ATTEMPTS {
            let asks = self.ask_store().overview(crate::asks::overview::Scope::Admission)?;
            let prepared = self.prepare_list_admission(session, &asks)?;
            if let Some(listed) = self.commit_list_admission(session, prepared)? { return Ok(listed); }
        }
        // A rollback or interrupted cross-store commit can leave the queue's
        // stamp ahead of the durable asks. Prepare the recovery outside both
        // locks, then prove that both snapshots still match.
        let asks = self.ask_store().overview(crate::asks::overview::Scope::Admission)?;
        let prepared = self.prepare_admission_listing(session, &asks, true)?;
        if prepared.before.as_ref().is_some_and(|before| before.admission_asks_revision > asks.revision) {
            if let Some(listing) = self.ask_store().inspect_revision(|revision| {
                if revision != prepared.asks_revision { return Ok(None); }
                self.commit_admission_listing(session, prepared, true)
            })?? {
                return Ok(listing);
            }
        }
        Err(crate::asks::pause_admission::Deferred.into())
    }

    /// Lock-free part of [`Self::list_admission`]: the committed session
    /// state (a short user-input store read) and the projection over `asks`.
    pub(crate) fn prepare_list_admission(&self, session: &str, asks: &crate::asks::store::AskState) -> anyhow::Result<PreparedAdmission> {
        self.prepare_admission_listing(session, asks, false)
    }

    fn prepare_admission_listing(&self, session: &str, asks: &crate::asks::store::AskState, restamp: bool) -> anyhow::Result<PreparedAdmission> {
        let (before, revision) = self.db.read(|tx| sql::selected(tx.sql(), session, &[], true))?;
        let prior = before.as_ref();
        let mut bus_reader = self.admission_bus_reader()?;
        let bus_version = Self::prepare_admission_bus_version(bus_reader.as_ref())?
            .ok_or(crate::asks::pause_admission::Deferred)?;
        if !restamp && prior.is_some_and(|prior| prior.admission_asks_revision > asks.revision) {
            return Ok(PreparedAdmission { before, revision, asks_revision: asks.revision, bus_version, bus_reader, projection: None });
        }
        let mut projection = admission_projection(prior);
        let admission = self.sync_admission(session, &mut projection, asks)?;
        if bus_reader.is_none() { bus_reader = self.admission_bus_reader()?; }
        let current_bus_version = Self::prepare_admission_bus_version(bus_reader.as_ref())?
            .ok_or(crate::asks::pause_admission::Deferred)?;
        let projection = (current_bus_version == bus_version)
            .then_some((projection, admission));
        Ok(PreparedAdmission { before, revision, asks_revision: asks.revision, bus_version, bus_reader, projection })
    }

    /// Compare-and-write part of [`Self::list_admission`]: `None` (nothing
    /// written) when the prepared projection is stale.
    pub(crate) fn commit_list_admission(&self, session: &str, prepared: PreparedAdmission) -> anyhow::Result<Option<(u64, Vec<UserInputQueueItem>, Option<UserInputQueuePause>, super::admission::AdmissionSnapshot)>> {
        self.commit_admission_listing(session, prepared, false)
    }

    fn commit_admission_listing(&self, session: &str, prepared: PreparedAdmission, restamp: bool) -> anyhow::Result<Option<(u64, Vec<UserInputQueueItem>, Option<UserInputQueuePause>, super::admission::AdmissionSnapshot)>> {
        let PreparedAdmission { before, revision, asks_revision, bus_version, bus_reader, projection } = prepared;
        let Some((projection, admission)) = projection else { return Ok(None) };
        let prior = before.as_ref();
        let changed = restamp || prior.is_none_or(|prior| !prior.admission.persisted_eq(&projection.admission));
        if !changed {
            return Ok(Some((projection.queue_revision, prior.map(positioned_items).unwrap_or_default(), projection.pause, admission)));
        }
        match Self::admission_bus_version(bus_reader.as_ref()) {
            Ok(current) if current == bus_version => {}
            Ok(_) => return Ok(None),
            Err(error) if crate::store::sqlite_contention::describe(&error).is_some() => return Ok(None),
            Err(error) => return Err(error),
        }
        let commit = |tx: &mut crate::store::WriteTx<'_>| {
            if sql::revision(tx.sql(), session)? != revision { return Ok(false); }
            let mut state = before.clone().unwrap_or_default();
            if !restamp && state.admission_asks_revision > asks_revision { return Ok(false); }
            state.admission = projection.admission.clone();
            state.admission_asks_revision = asks_revision;
            sql::apply(tx, session, revision, prior, Some(&state))?;
            Ok(true)
        };
        let committed = if restamp { self.db.try_write(commit)?.unwrap_or(false) } else { self.db.write(commit)? };
        if !committed { return Ok(None); }
        super::admission::changed(session);
        Ok(Some((projection.queue_revision, prior.map(positioned_items).unwrap_or_default(), projection.pause, admission)))
    }

    pub fn admission(&self, session: &str) -> anyhow::Result<super::admission::AdmissionSnapshot> {
        // Match list_admission's snapshot boundary. Bus and configuration
        // reads must not hold the host-wide AskStore lock.
        let asks = self.ask_store().overview(crate::asks::overview::Scope::Admission)?;
        self.admission_with_state(session, &asks)
    }

    pub fn admission_with_state(&self, session: &str, asks: &crate::asks::store::AskState) -> anyhow::Result<super::admission::AdmissionSnapshot> {
        let mut state = self.read_session(session, &[], true,
            |store| Ok(admission_projection(store.sessions.get(session))))?;
        self.sync_admission(session, &mut state, asks)
    }

    /// Read the numbered queue when the caller has no use for ride-alongs.
    pub fn numbered_admission(&self, session: &str) -> anyhow::Result<super::admission::AdmissionSnapshot> {
        let asks = self.ask_store().overview(crate::asks::overview::Scope::Admission)?;
        self.numbered_admission_with_state(session, &asks)
    }

    pub fn owner_numbered_admission(&self, session: &str) -> anyhow::Result<super::admission::AdmissionSnapshot> {
        let state = crate::asks::pause_admission::owner_start_view(&self.ask_store(), session)?
            .ok_or(crate::asks::pause_admission::Deferred)?;
        self.numbered_admission_with_state(session, &state)
    }

    /// Offline scheduling needs numbered order and holds, but cannot consume
    /// ridealongs. Avoid bus/config reads used only by the full presentation.
    pub(crate) fn numbered_admission_with_state(&self, session: &str, asks: &crate::asks::store::AskState) -> anyhow::Result<super::admission::AdmissionSnapshot> {
        self.read_session(session, &[], true, |store| {
            let mut state = admission_projection(store.sessions.get(session));
            let mut admission = Self::sync_numbered(session, &mut state, asks)?;
            admission.next_step.clear();
            admission.current_turn = None;
            admission.ridealongs_held = None;
            Ok(admission)
        })
    }

    fn admission_bus_reader(&self) -> anyhow::Result<Option<rusqlite::Connection>> {
        if !self.host_queue { return Ok(None); }
        let path = super::agent_bus_state::agent_bus_message_repository()?.database_path();
        if !path.is_file() { return Ok(None); }
        let db = super::hot_store::read_connection(&path)?;
        db.busy_timeout(std::time::Duration::ZERO)?;
        Ok(Some(db))
    }

    fn admission_bus_version(db: Option<&rusqlite::Connection>) -> anyhow::Result<AdmissionBusVersion> {
        let Some(db) = db else { return Ok([None; 2]); };
        let tx = db.unchecked_transaction()?;
        use super::hot_store;
        if !hot_store::table_exists(&tx, "hot_store_meta")? { return Ok([None; 2]); }
        let read = |name| hot_store::meta(&tx, name).map(|row| row.filter(|(_, verified)| *verified).map(|(generation, _)| generation));
        Ok([read("agent_bus")?, read(super::agent_bus_state::ADMISSION_EVIDENCE_STORE)?])
    }

    fn prepare_admission_bus_version(db: Option<&rusqlite::Connection>) -> anyhow::Result<Option<AdmissionBusVersion>> {
        match retry_admission_read("management-state", "busVersion", 0, || Self::admission_bus_version(db)) {
            Ok(version) => Ok(Some(version)),
            Err(error) if crate::store::sqlite_contention::describe(&error).is_some() => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// A cross-process invalidation hint only. A queue read for a dispatch
    /// or hold mutation must still use prepare_scheduler_admission.
    pub(crate) fn scheduler_queue_head(&self) -> anyhow::Result<crate::store::StoreHead> {
        self.db.read(|tx| tx.head(crate::store::spec("user-input")))
    }

    pub(crate) fn prepare_scheduler_admission(
        &self, session: &str, asks: &crate::asks::store::AskState, online: bool,
    ) -> anyhow::Result<Option<SchedulerAdmission>> {
        let mut bus_reader = if online { self.admission_bus_reader()? } else { None };
        let Some(bus_version) = Self::prepare_admission_bus_version(bus_reader.as_ref())? else {
            return Ok(None);
        };
        let (before, queue_revision) = retry_admission_read("owner-input", "queueRows", 5_000, || {
            self.db.read(|tx| sql::selected(tx.sql(), session, &[], true))
        })?;
        let mut projection = admission_projection(before.as_ref());
        let snapshot = if online {
            retry_admission_read("management-state", "projectionReads", 5_000, || {
                let mut candidate = projection.clone();
                self.sync_admission(session, &mut candidate, asks)
            })?
        } else {
            Self::sync_numbered(session, &mut projection, asks)?
        };
        if online && bus_reader.is_none() { bus_reader = self.admission_bus_reader()?; }
        if online && Self::prepare_admission_bus_version(bus_reader.as_ref())? != Some(bus_version) {
            return Ok(None);
        }
        let queue_reader = super::hot_store::read_connection(self.db.path())?;
        queue_reader.busy_timeout(std::time::Duration::ZERO)?;
        Ok(Some(SchedulerAdmission { snapshot, asks_revision: asks.revision, queue_revision, queue_reader, bus_version, bus_reader }))
    }

    pub(crate) fn scheduler_admission_is_current(
        &self, session: &str, asks: &crate::asks::store::AskState, online: bool, plan: &SchedulerAdmission,
    ) -> bool {
        asks.revision == plan.asks_revision
            && sql::revision(&plan.queue_reader, session).is_ok_and(|revision| revision == plan.queue_revision)
            && (!online || Self::admission_bus_version(plan.bus_reader.as_ref()).is_ok_and(|version| version == plan.bus_version))
    }

    /// AskStore calls this while holding its write lock. Every other path takes
    /// the ask lock before the owner lock, so registration and moves serialize.
    pub(crate) fn sync_asks(&self, before: &crate::asks::store::AskState, asks: &crate::asks::store::AskState) -> anyhow::Result<()> {
        Self::sync_asks_mode(Some(self), before, asks, false, None, None)?.expect("blocking owner writer");
        Ok(())
    }

    pub(crate) fn wait_for_ask_writer(&self, busy: crate::store::db::WriteBusy,
        remaining: &mut std::time::Duration,
    ) -> anyhow::Result<()> {
        self.db.wait_for_writer(busy, remaining)
    }

    pub(crate) fn queue_ask_turn(&self) -> crate::store::db::WriterTurn<'_> {
        self.db.wait_for_turn()
    }

    pub(crate) fn sync_asks_mode(
        queue: Option<&Self>, before: &crate::asks::store::AskState, asks: &crate::asks::store::AskState, try_only: bool,
        turn: Option<crate::store::db::WriterTurn<'_>>,
        check_path: Option<&dyn Fn() -> anyhow::Result<()>>,
    ) -> anyhow::Result<Result<(), AskSyncWait>> {
        let prior_revision = before.revision;
        let mut sessions = std::collections::BTreeSet::new();
        let mut metadata_only = std::collections::BTreeSet::new();
        use crate::agent_management::roster_map::Delta;
        let changed = asks.asks.diff(&before.asks);
        for change in &changed {
            let id = match change {
                Delta::Put(id, ask) => {
                    if before.asks.get(*id).is_some_and(|old| {
                        old.target_cutex_session_id == ask.target_cutex_session_id
                            && old.execution == ask.execution
                            && old.resume_pending() == ask.resume_pending()
                            && super::admission::is_numbered_ask(old) == super::admission::is_numbered_ask(ask)
                            && old.seq == ask.seq
                            && old.created_at == ask.created_at
                            && old.hold == ask.hold
                    }) {
                        // Activity, token usage and artifact observations do
                        // not change the numbered projection. Keep the wake
                        // signal without taking the owner DB writer under AskStore.
                        metadata_only.insert(ask.target_cutex_session_id.clone());
                        continue;
                    }
                    sessions.insert(ask.target_cutex_session_id.clone());
                    *id
                }
                Delta::Delete(id) => *id,
            };
            if let Some(old) = before.asks.get(id) { sessions.insert(old.target_cutex_session_id.clone()); }
        }
        if !crate::asks::shared::Shared::ptr_eq(&before.deliveries, &asks.deliveries) {
            for (id, delivery) in asks.deliveries.iter().chain(before.deliveries.iter()) {
                if before.deliveries.get(id) != asks.deliveries.get(id) { sessions.insert(delivery.requester_cutex_session_id.clone()); }
            }
        }
        for session in asks.pauses.keys().chain(before.pauses.keys()).chain(asks.leases.keys()).chain(before.leases.keys()) {
            if before.pauses.get(session) != asks.pauses.get(session) || before.leases.get(session) != asks.leases.get(session) { sessions.insert(session.clone()); }
        }
        let notify_metadata = || {
            for session in metadata_only.difference(&sessions) { super::admission::changed(session); }
        };
        // Never wake a session for a discarded control plan. Keep the
        // ordinary writer's original notification order, including errors.
        if !try_only || sessions.is_empty() { notify_metadata(); }
        if sessions.is_empty() { return Ok(Ok(())); }
        let Some(queue) = queue else { return Ok(Err(AskSyncWait::Open)); };
        let approved: std::collections::BTreeSet<String> = changed.into_iter().filter_map(|change| {
            let Delta::Put(id, ask) = change else { return None; };
            (ask.execution == crate::asks::model::ExecutionState::Queued
                && before.asks.get(id).is_some_and(|prior| prior.execution == crate::asks::model::ExecutionState::PendingReview))
                .then(|| id.clone())
        }).collect();
        let apply = |tx: &mut crate::store::WriteTx<'_>| -> anyhow::Result<()> {
            for session in &sessions {
                let (before, revision) = sql::selected(tx.sql(), session, &[], true)?;
                let mut state = before.clone().unwrap_or_default();
                let items = Self::numbered_items(session, &state, asks);
                state.admission.priority_asks = asks.asks.values().filter(|ask| ask.target_cutex_session_id == *session && ask.resume_pending()).map(|ask| ask.ask_id.clone()).collect();
                state.admission.sync_approved(items, &approved)?;
                if before.as_ref().is_none_or(|prior| !prior.admission.persisted_eq(&state.admission)) {
                    state.admission_asks_revision = state.admission_asks_revision.max(asks.revision.max(prior_revision).saturating_add(1));
                    sql::apply(tx, session, revision, before.as_ref(), Some(&state))?;
                }
            }
            Ok(())
        };
        if try_only {
            let result = match turn {
                Some(turn) => queue.db.try_begin_on_turn(Some(turn), apply)?,
                None => queue.db.try_begin_write(apply)?,
            };
            if let Err(busy) = result { return Ok(Err(AskSyncWait::Writer(busy))); }
            notify_metadata();
        } else {
            // Recheck after any local/SQLite writer wait and before COMMIT.
            // A stale prepared path aborts the draft, never repeats control.
            queue.db.write_guarded(apply, check_path)?;
        }
        for session in sessions { super::admission::changed(&session); }
        Ok(Ok(()))
    }

    fn sync_numbered(session: &str, state: &mut SessionInputState, asks: &crate::asks::store::AskState) -> anyhow::Result<super::admission::AdmissionSnapshot> {
        let items = Self::numbered_items(session, state, asks);
        state.admission.priority_asks = asks.asks.values().filter(|ask| ask.target_cutex_session_id == session && ask.resume_pending()).map(|ask| ask.ask_id.clone()).collect();
        state.admission.sync(items)
    }

    fn numbered_items(session: &str, state: &SessionInputState, asks: &crate::asks::store::AskState) -> Vec<super::admission::AdmissionItem> {
        let mut items = super::admission::ask_items(asks, session);
        let now = Utc::now();
        for stored in &state.items {
            let item = &stored.item;
            let state = if stored.held(now) { "held" }
                else if state.pause.is_some() && !item.bypass_pause { "paused" }
                else { "waiting" };
            items.push(super::admission::AdmissionItem {
                kind: "owner".into(), id: item.queue_id.clone(), position: 0, enqueued_at: item.created_at.clone(),
                state: state.into(),
                hold: None, delivery_kind: None, label: None, included_notes: Vec::new(),
            });
        }
        for item in &mut items {
            if let Some(prior) = state.admission.snapshot.items.iter().find(|prior| prior.kind == item.kind && prior.id == item.id) {
                item.included_notes = prior.included_notes.clone();
            }
        }
        items
    }

    fn sync_admission(&self, session: &str, state: &mut SessionInputState, asks: &crate::asks::store::AskState) -> anyhow::Result<super::admission::AdmissionSnapshot> {
        use super::control_timing::{Path, Stage, Trace};
        let mut timing = Trace::new(Path::AdmissionProjection);
        timing.stage(Stage::Dispatch);
        Self::sync_numbered(session, state, asks)?;
        let mut next_step = super::admission::ask_next_step(asks, session);
        if self.host_queue {
            let (notes, messages) = timing.dispatch_step("busProjection", || {
                #[cfg(test)]
                if let Some(probe) = ON_BUS_PROJECTION.take() { probe(); }
                super::agent_bus_state::agent_bus_message_repository()?.pending_admission_projection(session, asks)
            })?;
            next_step.extend(messages);
            let mut attached = false;
            let mut notes_changed = false;
            for item in &mut state.admission.snapshot.items {
                let expected = if !attached && item.kind == "ask" && (item.state == "waiting" || item.hold.as_deref() == Some("targetBusy")) {
                    attached = true;
                    notes.clone()
                } else { Vec::new() };
                if item.included_notes != expected { item.included_notes = expected; notes_changed = true; }
            }
            if notes_changed { state.admission.snapshot.revision = next_revision(state.admission.snapshot.revision)?; }
        }
        let mut ordered_automatic_input = None;
        if self.host_queue {
            let bus = super::agent_bus_state::agent_bus_message_repository()?;
            if timing.dispatch_step("session", || crate::agent_bus::busy_delivery::ordered_for_session(session)) {
                let queue = super::automatic_input::AutomaticInputQueue::at_management_root(
                    &crate::config::paths::runtime_dir()?.join("management-v2"));
                let busy = asks.presence.get(session).is_some_and(|p| p.busy);
                let mut next_step_at = None;
                if busy {
                    let candidates = timing.dispatch_step("automaticCandidates", || queue.pending(session, asks, bus))?;
                    let deadline = timing.dispatch_step("automaticWindow", || queue.current_window(session))?
                        .filter(|window| window.anchored_in(&candidates))
                        .and_then(|window| window.deadline());
                    next_step_at = deadline.map(|at| at.to_rfc3339());
                    let now = Utc::now();
                    for row in &mut next_step {
                        if row.eligible && row.held.is_none() && candidates.iter().any(|item| item.id == row.id && !item.skip_wait) {
                            row.timing = if deadline.is_some_and(|at| at <= now) { "nextStep" } else { "afterTurn" }.into();
                            row.next_step_at.clone_from(&next_step_at);
                        }
                    }
                }
                ordered_automatic_input = Some(super::admission::OrderedAutomaticTiming { busy, next_step_at });
            }
            if next_step.iter().any(|row| row.delivery_kind == "answer" && row.eligible && row.wait_reason.is_none()) {
                if let Some(context) = timing.dispatch_step("resultContext", || crate::asks::result_coalescing::context_for_session(session)) {
                    super::admission::project_result_window(
                        &mut next_step, asks, session, context,
                        timing.dispatch_step("config", || crate::config::store::load_codez_config().agent_bus.result_coalescing),
                        Utc::now(), state.admission.snapshot.items.iter()
                            .any(|item| item.state == "waiting" && item.hold.is_none()),
                    );
                }
            }
        }
        next_step.sort_by(|a, b| a.enqueued_at.cmp(&b.enqueued_at).then(a.id.cmp(&b.id)));
        let current_turn = if self.host_queue { super::admission::current_turn(session, asks) } else { None };
        let ridealongs_held = crate::asks::control::stop_held(asks, session)
            .then(|| crate::asks::control::HELD_OWNER_STOP.to_string());
        // The one-shot owner yield lives in this daemon's memory only.
        let owner_yielded = self.host_queue && super::admission::owner_yielded(session);
        let auto_retry = self.host_queue.then(||
            super::model_overload_retry::auto_retry_default(session, asks.leases.get(session))).flatten()
            .filter(|retry| retry.holds_admission);
        super::admission::project_auto_retry(&mut next_step, auto_retry.as_ref());
        let snapshot = &mut state.admission.snapshot;
        if serde_json::to_value(&snapshot.next_step)? != serde_json::to_value(&next_step)?
            || snapshot.current_turn != current_turn
            || snapshot.ridealongs_held != ridealongs_held
            || snapshot.owner_yielded != owner_yielded
            || snapshot.auto_retry != auto_retry
            || snapshot.ordered_automatic_input != ordered_automatic_input
        {
            snapshot.revision = next_revision(snapshot.revision)?;
        }
        snapshot.next_step = next_step;
        snapshot.current_turn = current_turn;
        snapshot.ridealongs_held = ridealongs_held;
        snapshot.owner_yielded = owner_yielded;
        snapshot.auto_retry = auto_retry;
        snapshot.ordered_automatic_input = ordered_automatic_input;
        timing.status(200);
        // Idle delivery stalls are daemon memory: shown on reads, never persisted
        // and never part of the admission revision (`delivery_stall::stamp`).
        let mut view = snapshot.clone();
        super::delivery_stall::project(session, &mut view.next_step);
        Ok(view)
    }

    /// Only the moved owner's fractional key changes. The source queue vector
    /// follows that projection for existing flush/steer readers.
    pub fn move_admission_item(&self, session: &str, queue_id: &str, expected: u64,
        before: Option<&super::admission::AdmissionRef>, may_pass: bool,
    ) -> anyhow::Result<(super::admission::AdmissionSnapshot, u64, Vec<UserInputQueueItem>, bool)> {
        let (mut admission, revision, items, passed) =
            self.move_admission_item_with(session, queue_id, expected, before, may_pass, || Ok(()))?;
        // The stored snapshot it returns has no stall view (Management reads add it).
        super::delivery_stall::project(session, &mut admission.next_step);
        Ok((admission, revision, items, passed))
    }

    pub(super) fn move_admission_item_with(&self, session: &str, queue_id: &str, expected: u64,
        before: Option<&super::admission::AdmissionRef>, may_pass: bool,
        mut after_prepare: impl FnMut() -> anyhow::Result<()>,
    ) -> anyhow::Result<(super::admission::AdmissionSnapshot, u64, Vec<UserInputQueueItem>, bool)> {
        let move_item = |state: &mut SessionInputState| {
            if state.admission.snapshot.order_revision != expected {
                return Err(QueueRevisionConflict { expected, current: state.admission.snapshot.order_revision }.into());
            }
            let prior = state.admission.snapshot.clone();
            let changed = state.admission.move_owner(queue_id, before, may_pass)?;
            if changed {
                let moved = state.admission.snapshot.items.iter().position(|item| item.kind == "owner" && item.id == queue_id).expect("moved owner");
                let old = prior.items.iter().position(|item| item.kind == "owner" && item.id == queue_id).expect("original owner");
                for item in &state.items {
                    if state.identities.get(&item.item.client_user_message_id).is_some_and(|identity| identity.delivery.is_some()) {
                        let blocking = item.item.queue_id == queue_id || (moved < old && prior.items[moved..old].iter().any(|entry| entry.kind == "owner" && entry.id == item.item.queue_id));
                        if blocking { return Err(QueueMoveError::DeliveryBlocked(item.item.queue_id.clone()).into()); }
                    }
                }
                let owners: Vec<&str> = state.admission.snapshot.items.iter().filter(|item| item.kind == "owner").map(|item| item.id.as_str()).collect();
                state.items.sort_by_key(|stored| owners.iter().position(|id| *id == stored.item.queue_id).expect("registered owner"));
                state.queue_revision = next_revision(state.queue_revision)?;
            }
            Ok((state.admission.snapshot.clone(), state.queue_revision, positioned_items(state), changed))
        };
        // Recovery can repair an ahead-of-asks stamp after a rollback. Like
        // ordinary attempts, prepare even the last projection outside both
        // locks and only install it if all three versions still match.
        for attempt in 0..=LIST_ADMISSION_ATTEMPTS {
            let recovery = attempt == LIST_ADMISSION_ATTEMPTS;
            let snapshot = self.ask_store().overview(crate::asks::overview::Scope::Admission)?;
            let prepared = match self.prepare_admission_listing(session, &snapshot, recovery) {
                Ok(prepared) => prepared,
                Err(error) if crate::asks::pause_admission::is_deferred(&error) => continue,
                Err(error) => return Err(error),
            };
            let Some((projection, _)) = prepared.projection else { continue };
            if !recovery { after_prepare()?; }
            let result = self.ask_store().inspect(|asks| {
                if asks.revision != prepared.asks_revision { return Ok(None); }
                match Self::admission_bus_version(prepared.bus_reader.as_ref()) {
                    Ok(current) if current == prepared.bus_version => {}
                    Ok(_) => return Ok(None),
                    Err(error) if crate::store::sqlite_contention::describe(&error).is_some() => return Ok(None),
                    Err(error) => return Err(error),
                }
                self.mutate_session_at(session, &[], true, Some(prepared.revision), |store| {
                    let state = store.sessions.entry(session.to_string()).or_default();
                    state.admission = projection.admission;
                    state.admission_asks_revision = asks.revision;
                    move_item(state)
                })
            })??;
            if let Some(result) = result { return Ok(result); }
        }

        Err(crate::asks::pause_admission::Deferred.into())
    }

    /// The queue's pause, if one is recorded.
    pub fn pause_state(&self, cutex_session_id: &str) -> anyhow::Result<Option<UserInputQueuePause>> {
        self.read_session(cutex_session_id, &[], false, |store| {
            Ok(store
                .sessions
                .get(cutex_session_id)
                .and_then(|state| state.pause.clone()))
        })
    }

    /// Hold the queue back (no auto-flush) until `resume`. A queue with no
    /// items is not paused (`QueuePauseDecision::Empty`); an existing pause is
    /// kept as it is.
    pub fn pause(
        &self,
        cutex_session_id: &str,
        reason: &str,
        turn_id: Option<String>,
    ) -> anyhow::Result<QueuePauseDecision> {
        self.pause_inner(cutex_session_id, reason, turn_id, None)
    }

    pub(super) fn stop_queue(
        &self,
        cutex_session_id: &str,
        turn_id: Option<String>,
        pending_held: bool,
    ) -> anyhow::Result<QueuePauseDecision> {
        self.pause_inner(cutex_session_id, super::queue_pause::REASON_INTERRUPTED, turn_id, Some(pending_held))
    }

    fn pause_inner(
        &self,
        cutex_session_id: &str,
        reason: &str,
        turn_id: Option<String>,
        stop_with_pending: Option<bool>,
    ) -> anyhow::Result<QueuePauseDecision> {
        let pending_held = stop_with_pending.unwrap_or(false);
        self.mutate_session(cutex_session_id, &[], true, |store| {
            if pending_held {
                store.sessions.entry(cutex_session_id.to_string()).or_default();
            }
            let Some(state) = store.sessions.get_mut(cutex_session_id) else {
                return Ok(QueuePauseDecision::Empty { revision: 0 });
            };
            if stop_with_pending.is_some() {
                for stored in &mut state.items {
                    if std::mem::take(&mut stored.item.bypass_pause) {
                        stored.item.revision = next_revision(stored.item.revision)?;
                        stored.item.updated_at = Utc::now().to_rfc3339();
                    }
                }
                if let Some(pause) = &mut state.pause {
                    pause.paused_at = Utc::now().to_rfc3339();
                    pause.reason = reason.to_string();
                    pause.turn_id = turn_id.clone();
                    state.queue_revision = next_revision(state.queue_revision)?;
                }
            }
            if let Some(pause) = &state.pause {
                return Ok(QueuePauseDecision::AlreadyPaused {
                    pause: pause.clone(),
                    revision: state.queue_revision,
                });
            }
            if state.items.is_empty() && !pending_held {
                return Ok(QueuePauseDecision::Empty {
                    revision: state.queue_revision,
                });
            }
            let pause = UserInputQueuePause {
                paused_at: Utc::now().to_rfc3339(),
                reason: reason.to_string(),
                turn_id,
            };
            state.pause = Some(pause.clone());
            state.queue_revision = next_revision(state.queue_revision)?;
            Ok(QueuePauseDecision::Paused {
                pause,
                revision: state.queue_revision,
            })
        })
    }

    /// Clear the pause. Returns the cleared pause and the new queue revision,
    /// or `None` when the queue was not paused.
    pub fn resume(
        &self,
        cutex_session_id: &str,
    ) -> anyhow::Result<Option<(UserInputQueuePause, u64)>> {
        self.mutate_session(cutex_session_id, &[], true, |store| {
            let Some(state) = store.sessions.get_mut(cutex_session_id) else {
                return Ok(None);
            };
            let Some(pause) = state.pause.take() else {
                return Ok(None);
            };
            state.queue_revision = next_revision(state.queue_revision)?;
            Ok(Some((pause, state.queue_revision)))
        })
    }

    pub(super) fn restore_cleanup_pause(
        &self, session: &str, expected: &UserInputQueuePause, previous: Option<UserInputQueuePause>,
    ) -> anyhow::Result<Option<u64>> {
        self.mutate_session(session, &[], true, |store| {
            let Some(state) = store.sessions.get_mut(session) else { return Ok(None); };
            if state.pause.as_ref() != Some(expected) { return Ok(None); }
            state.pause = previous;
            state.queue_revision = next_revision(state.queue_revision)?;
            Ok(Some(state.queue_revision))
        })
    }

    /// Let one queued item through a pause (`UserInputQueueItem::bypass_pause`).
    pub fn mark_bypass_pause(&self, cutex_session_id: &str, queue_id: &str) -> anyhow::Result<bool> {
        self.mutate_session(cutex_session_id, &[], true, |store| {
            let Some(stored) = store.sessions.get_mut(cutex_session_id).and_then(|state| {
                state
                    .items
                    .iter_mut()
                    .find(|stored| stored.item.queue_id == queue_id)
            }) else {
                return Ok(false);
            };
            stored.item.bypass_pause = true;
            Ok(true)
        })
    }

    /// The first eligible queue item. A paused queue permits only a bypass or
    /// an explicit flush. A known permanent failure requires individual action.
    pub fn next_flushable(
        &self,
        cutex_session_id: &str,
        ignore_pause: bool,
    ) -> anyhow::Result<Option<(String, String, UserInputQueueItem)>> {
        self.read_session(cutex_session_id, &[], true, |store| {
            let Some(state) = store.sessions.get(cutex_session_id) else {
                return Ok(None);
            };
            let paused = state.pause.is_some() && !ignore_pause;
            let now = Utc::now();
            Ok(state
                .items
                .iter()
                .find(|stored| !stored.held(now) && (!paused || stored.item.bypass_pause))
                .map(|stored| {
                    (
                        stored.management_request_id.clone(),
                        stored.thread_id.clone(),
                        stored.item.clone(),
                    )
                }))
        })
    }

    pub fn next_queue_retry(&self, session: &str) -> anyhow::Result<Option<chrono::DateTime<Utc>>> {
        self.read_session(session, &[], true, |store| {
            let now = Utc::now();
            Ok(store.sessions.get(session).into_iter().flat_map(|state| &state.items)
                .filter_map(|stored| stored.retry.as_ref().map(|retry| retry.not_before))
                .filter(|at| *at > now).min())
        })
    }

    pub fn queue_send_hold(&self, session: &str, queue_id: &str) -> anyhow::Result<Option<QueueSendHold>> {
        self.read_session(session, &[], true, |store| {
            Ok(store.sessions.get(session).and_then(|state| state.items.iter().find(|stored| stored.item.queue_id == queue_id))
                .and_then(|stored| {
                    if stored.permanent_failure { Some(QueueSendHold::Failed) }
                    else { stored.retry.as_ref().map(|retry| QueueSendHold::Backoff(retry.not_before)) }
                }))
        })
    }

    pub fn front(
        &self,
        cutex_session_id: &str,
    ) -> anyhow::Result<Option<(String, String, UserInputQueueItem)>> {
        self.read_session(cutex_session_id, &[], true, |store| {
            Ok(store
                .sessions
                .get(cutex_session_id)
                .and_then(|state| state.items.first())
                .map(|stored| {
                    (
                        stored.management_request_id.clone(),
                        stored.thread_id.clone(),
                        stored.item.clone(),
                    )
                }))
        })
    }

    pub fn update(
        &self,
        cutex_session_id: &str,
        queue_id: &str,
        expected_revision: u64,
        input: Vec<Value>,
    ) -> anyhow::Result<Option<UserInputQueueItem>> {
        self.update_with_provenance(cutex_session_id,queue_id,expected_revision,input,|_,_|Ok(None))
    }

    pub(crate) fn update_with_provenance(
        &self, cutex_session_id: &str, queue_id: &str, expected_revision: u64,
        mut input: Vec<Value>,
        source: impl Fn(&str,&UserInputQueueItem) -> anyhow::Result<Option<crate::personal_assistants::owner_instruction::IngressProof>>,
    ) -> anyhow::Result<Option<UserInputQueueItem>> {
        for item in &input {
            validate_user_input(item).map_err(anyhow::Error::msg)?;
        }
        record_image_dimensions(&mut input);
        self.mutate_with_dependency(cutex_session_id, &[], true, |store| {
            let Some(state) = store.sessions.get_mut(cutex_session_id) else {
                return Ok(None);
            };
            let Some((position, stored)) = state
                .items
                .iter_mut()
                .enumerate()
                .find(|(_, stored)| stored.item.queue_id == queue_id)
            else {
                return Ok(None);
            };
            if stored.item.revision != expected_revision {
                return Err(QueueRevisionConflict { expected: expected_revision, current: stored.item.revision }.into());
            }
            // Its input is (or may be) in native already: an edit would make
            // the queue item and the native history disagree.
            if state
                .identities
                .get(&stored.item.client_user_message_id)
                .is_some_and(|identity| identity.delivery.is_some())
            {
                return Err(QueueInputAlreadySubmitted.into());
            }
            let identity_sha256 = canonical_input_identity(&stored.item.origin, &input)?;
            if let Some(identity) = state.identities.get_mut(&stored.item.client_user_message_id) {
                if identity.canonical_sha256 != identity_sha256 && identity.owner_image_source {
                    identity.owner_image_merge = super::owner_images::stage_queue_input(
                        cutex_session_id, &stored.item.client_user_message_id, &identity_sha256, &input,
                        &[(&stored.item, &identity.canonical_sha256, identity.owner_image_merge.as_deref())],
                    )?;
                    identity.owner_image_source = identity.owner_image_merge.is_some();
                }
            }
            stored.item.revision = next_revision(stored.item.revision)?;
            stored.item.input = input.clone();
            stored.item.updated_at = Utc::now().to_rfc3339();
            let client_user_message_id = stored.item.client_user_message_id.clone();
            let source_thread = stored.thread_id.clone();
            let mut item = stored.item.clone();
            item.position = position as u64;
            if let Some(identity) = state.identities.get_mut(&client_user_message_id) {
                if identity.canonical_sha256 != identity_sha256 {
                    stored.permanent_failure = false;
                    stored.retry = None;
                    (identity.owner_instruction_token,identity.owner_instruction_owner) = source(&source_thread,&item)?
                        .map(crate::personal_assistants::owner_instruction::IngressProof::into_parts).unzip();
                }
                identity.canonical_sha256 = identity_sha256;
            }
            state.queue_revision = next_revision(state.queue_revision)?;
            Ok(Some(item))
        })
    }

    /// Atomic merge of queued owner inputs (054 C2, owner queue merge): the
    /// first item keeps its queueId / clientUserMessageId / position and takes
    /// `input` (default: every item's input in the given order); the others
    /// are removed. One store write; every item must match its expected
    /// revision and none may be in native yet. Returns (merged, removed).
    pub fn merge(
        &self,
        cutex_session_id: &str,
        items: &[(String, u64)],
        input: Option<Vec<Value>>,
    ) -> anyhow::Result<Option<(UserInputQueueItem, Vec<UserInputQueueItem>)>> {
        self.merge_with_provenance(cutex_session_id,items,input,|_,_|Ok(None))
    }

    pub(crate) fn merge_with_provenance(
        &self, cutex_session_id: &str, items: &[(String,u64)], mut input: Option<Vec<Value>>,
        source: impl Fn(&str,&UserInputQueueItem) -> anyhow::Result<Option<crate::personal_assistants::owner_instruction::IngressProof>>,
    ) -> anyhow::Result<Option<(UserInputQueueItem,Vec<UserInputQueueItem>)>> {
        if let Some(input) = &input {
            for item in input {
                validate_user_input(item).map_err(anyhow::Error::msg)?;
            }
        }
        if let Some(input) = &mut input { record_image_dimensions(input); }
        self.mutate_with_dependency(cutex_session_id, &[], true, |store| {
            let Some(state) = store.sessions.get_mut(cutex_session_id) else {
                return Ok(None);
            };
            let mut indexes = Vec::new();
            for (queue_id, expected) in items {
                let Some(index) = state.items.iter().position(|stored| &stored.item.queue_id == queue_id) else {
                    return Ok(None);
                };
                let stored = &state.items[index].item;
                if stored.revision != *expected {
                    return Err(QueueRevisionConflict { expected: *expected, current: stored.revision }.into());
                }
                if state.identities.get(&stored.client_user_message_id).is_some_and(|identity| identity.delivery.is_some()) {
                    return Err(QueueInputAlreadySubmitted.into());
                }
                indexes.push(index);
            }
            let explicit_replacement = input.is_some();
            let all_owner = indexes.iter().all(|index| state.identities.get(&state.items[*index].item.client_user_message_id)
                .is_some_and(|identity|identity.owner_instruction_owner == Some(true)));
            let merged_input = match input.clone() {
                Some(input) => input,
                None => indexes.iter().flat_map(|index| state.items[*index].item.input.clone()).collect(),
            };
            let now = Utc::now().to_rfc3339();
            let first = indexes[0];
            let survivor = &state.items[first].item;
            let identity_sha256 = canonical_input_identity(&survivor.origin, &merged_input)?;
            let sources: Vec<_> = indexes.iter().filter_map(|index| {
                let item = &state.items[*index].item;
                let identity = state.identities.get(&item.client_user_message_id)?;
                identity.owner_image_source.then_some((item, identity.canonical_sha256.as_str(), identity.owner_image_merge.as_deref()))
            }).collect();
            let owner_image_merge = super::owner_images::stage_queue_input(
                cutex_session_id, &survivor.client_user_message_id, &identity_sha256, &merged_input, &sources,
            )?;
            {
                state.items[first].permanent_failure = false;
                state.items[first].retry = None;
                let stored = &mut state.items[first].item;
                stored.revision = next_revision(stored.revision)?;
                stored.input = merged_input;
                stored.updated_at = now.clone();
            }
            let survivor_id = state.items[first].item.client_user_message_id.clone();
            if let Some(identity) = state.identities.get_mut(&survivor_id) {
                if identity.canonical_sha256 != identity_sha256 {
                    let proof = if explicit_replacement || all_owner {
                        source(&state.items[first].thread_id,&state.items[first].item)?
                    } else { None };
                    (identity.owner_instruction_token,identity.owner_instruction_owner) = proof
                        .map(crate::personal_assistants::owner_instruction::IngressProof::into_parts).unzip();
                }
                identity.canonical_sha256 = identity_sha256;
                identity.owner_image_source = owner_image_merge.is_some();
                identity.owner_image_merge = owner_image_merge;
            }
            let survivor_queue_id = state.items[first].item.queue_id.clone();
            let mut removed = Vec::new();
            let mut rest: Vec<usize> = indexes[1..].to_vec();
            rest.sort_unstable_by(|a, b| b.cmp(a));
            for index in rest {
                let mut item = state.items.remove(index).item;
                state.admission.remove_owner(&item.queue_id)?;
                item.revision = next_revision(item.revision)?;
                item.updated_at = now.clone();
                removed.push(item);
            }
            removed.reverse();
            let position = state.items.iter().position(|stored| stored.item.queue_id == survivor_queue_id).unwrap_or(0);
            let mut merged = state.items[position].item.clone();
            merged.position = position as u64;
            state.queue_revision = next_revision(state.queue_revision)?;
            Ok(Some((merged, removed)))
        })
    }

    pub fn remove(
        &self,
        cutex_session_id: &str,
        queue_id: &str,
        expected_revision: u64,
    ) -> anyhow::Result<Option<UserInputQueueItem>> {
        self.remove_with(cutex_session_id, queue_id, expected_revision, |_| Ok(()))
    }

    pub(super) fn remove_with(
        &self,
        cutex_session_id: &str,
        queue_id: &str,
        expected_revision: u64,
        before_remove: impl FnOnce(&UserInputQueueItem) -> anyhow::Result<()>,
    ) -> anyhow::Result<Option<UserInputQueueItem>> {
        self.mutate_session(cutex_session_id, &[], true, |store| {
            let Some(state) = store.sessions.get_mut(cutex_session_id) else {
                return Ok(None);
            };
            let Some(index) = state
                .items
                .iter()
                .position(|stored| stored.item.queue_id == queue_id)
            else {
                return Ok(None);
            };
            if state.items[index].item.revision != expected_revision {
                return Err(QueueRevisionConflict { expected: expected_revision, current: state.items[index].item.revision }.into());
            }
            before_remove(&state.items[index].item)?;
            let mut removed = state.items.remove(index).item;
            state.admission.remove_owner(queue_id)?;
            removed.revision = next_revision(removed.revision)?;
            removed.updated_at = Utc::now().to_rfc3339();
            if state.items.is_empty() {
                // Nothing left to hold back.
                state.pause = None;
            }
            state.queue_revision = next_revision(state.queue_revision)?;
            Ok(Some(removed))
        })
    }

    pub fn snapshot(&self, cutex_session_id: &str) -> anyhow::Result<Vec<Value>> {
        let (_, items) = self.list(cutex_session_id)?;
        items
            .into_iter()
            .map(serde_json::to_value)
            .collect::<Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub fn clear_session(&self, cutex_session_id: &str) -> anyhow::Result<()> {
        self.mutate_session(cutex_session_id, &[], false, |store| {
            store.sessions.remove(cutex_session_id);
            Ok(())
        })
    }

    pub fn prune_unbound_image_inputs(&self) -> anyhow::Result<()> {
        let mut after = (String::new(), String::new(), String::new());
        // Lock order: queue writer then images writer. The callback reads the
        // identity on this same queue transaction, without reacquiring a lock.
        while let Some(last) = retry_dependency(|| self.db.write(|tx| {
            super::owner_images::prune_unbound_batch(&after, |session, message, binding| {
                Ok(sql::identity(tx.sql(), session, message)?.is_some_and(|identity|
                    identity.owner_image_source && identity.owner_image_merge.as_deref() == Some(binding)))
            })
        }))? {
            after = last;
        }
        Ok(())
    }

    fn mutate_with_dependency<T>(&self, session: &str, identities: &[&str], queue: bool,
        action: impl Fn(&mut UserInputStateStore) -> anyhow::Result<T>) -> anyhow::Result<T> {
        retry_dependency(|| self.mutate_session(session, identities, queue, &action))
    }

    fn mutate_session<T>(&self, session: &str, identities: &[&str], queue: bool,
        action: impl FnOnce(&mut UserInputStateStore) -> anyhow::Result<T>) -> anyhow::Result<T> {
        self.mutate_session_at(session, identities, queue, None, action)?
            .context("unconditional queue mutation did not run")
    }

    fn mutate_session_at<T>(&self, session: &str, identities: &[&str], queue: bool,
        expected: Option<u64>, action: impl FnOnce(&mut UserInputStateStore) -> anyhow::Result<T>,
    ) -> anyhow::Result<Option<T>> {
        let mutate = |tx: &mut crate::store::WriteTx<'_>| {
            if let Some(expected) = expected {
                if sql::revision(tx.sql(), session)? != expected { return Ok(None); }
            }
            let pruned = sql::prune(tx, Utc::now())?;
            let (before, revision) = sql::selected(tx.sql(), session, identities, queue)?;
            let mut scoped = UserInputStateStore::default();
            if let Some(state) = &before { scoped.sessions.insert(session.into(), state.clone()); }
            let result = action(&mut scoped)?;
            let changed = sql::apply(tx, session, revision, before.as_ref(), scoped.sessions.get(session))?;
            Ok(Some((result, changed, pruned)))
        };
        let result = if expected.is_some() {
            self.db.try_write(mutate)?.flatten()
        } else {
            self.db.write(mutate)?
        };
        let Some((result, changed, pruned)) = result else { return Ok(None) };
        for id in pruned { super::admission::changed(&id); }
        if changed { super::admission::changed(session); }
        Ok(Some(result))
    }

    fn read_session<T>(&self, session: &str, identities: &[&str], queue: bool,
        action: impl FnOnce(&UserInputStateStore) -> anyhow::Result<T>) -> anyhow::Result<T> {
        self.db.read(|tx| {
            let (state, _) = sql::selected(tx.sql(), session, identities, queue)?;
            let mut scoped = UserInputStateStore::default();
            if let Some(state) = state { scoped.sessions.insert(session.into(), state); }
            action(&scoped)
        })
    }
}

#[cfg(test)]
impl UserInputRepository {
    fn read<T>(&self, action: impl FnOnce(&UserInputStateStore) -> anyhow::Result<T>) -> anyhow::Result<T> {
        self.db.read(|tx| action(&sql::test_dump(tx.sql())?))
    }
    fn mutate<T>(&self, action: impl FnOnce(&mut UserInputStateStore) -> anyhow::Result<T>) -> anyhow::Result<T> {
        self.db.write(|tx| {
            let before = sql::test_dump(tx.sql())?;
            let mut after = before.clone();
            let result = action(&mut after)?;
            let keys: std::collections::BTreeSet<_> = before.sessions.keys().chain(after.sessions.keys()).collect();
            for key in keys {
                let rev = sql::revision(tx.sql(), key)?;
                sql::apply(tx,key,rev,before.sessions.get(key),after.sessions.get(key))?;
            }
            Ok(result)
        })
    }
    fn dump(&self) -> UserInputStateStore { self.db.read(|tx| sql::test_dump(tx.sql())).unwrap() }
}

/// Only expired bookkeeping is discarded. Queued inputs and unresolved native
/// sends keep their identities until delivery is settled.
#[cfg(test)]
fn prune_identities(store: &mut UserInputStateStore, now: chrono::DateTime<Utc>) {
    let cutoff = now - chrono::Duration::days(IDENTITY_RETENTION_DAYS);
    for state in store.sessions.values_mut() {
        let queued: std::collections::HashSet<_> = state.items.iter()
            .map(|stored| stored.item.client_user_message_id.as_str()).collect();
        state.identities.retain(|id, identity| {
            if queued.contains(id.as_str()) { return true; }
            let at = match &identity.delivery {
                Some(InputDelivery::Sending { .. } | InputDelivery::Unknown { .. }) => return true,
                Some(InputDelivery::Accepted { accepted_at, .. }) => accepted_at,
                None => &identity.first_seen_at,
            };
            chrono::DateTime::parse_from_rfc3339(at).map_or(true, |at| at >= cutoff)
        });
    }
}

/// Scratch state for admission calculations. Neither sync_numbered nor
/// sync_admission reads identities; listings still resolve delivery status
/// against the original locked state via positioned_items.
fn admission_projection(state: Option<&SessionInputState>) -> SessionInputState {
    match state {
        Some(state) => SessionInputState {
            queue_revision: state.queue_revision,
            admission: state.admission.clone(),
            items: state.items.clone(),
            identities: BTreeMap::new(),
            pause: state.pause.clone(),
            admission_asks_revision: state.admission_asks_revision,
        },
        None => SessionInputState::default(),
    }
}

fn positioned_items(state: &SessionInputState) -> Vec<UserInputQueueItem> {
    state
        .items
        .iter()
        .enumerate()
        .map(|(position, stored)| {
            let mut item = stored.item.clone();
            item.position = position as u64;
            item.delivery = match state
                .identities
                .get(&item.client_user_message_id)
                .and_then(|identity| identity.delivery.as_ref())
            {
                Some(InputDelivery::Sending { .. }) => Some("sending".to_string()),
                Some(InputDelivery::Unknown { .. }) => Some("unknown".to_string()),
                _ => None,
            };
            item
        })
        .collect()
}

pub(crate) fn input_identity_sha256(params: &UserInputSubmitParams) -> anyhow::Result<String> {
    canonical_input_identity(&params.origin, &params.input)
}

fn canonical_input_identity(origin: &UserInputOrigin, input: &[Value]) -> anyhow::Result<String> {
    // A retry after retention must keep its original identity even when the
    // local file can no longer supply these daemon-recorded display fields.
    let mut input = input.to_vec();
    for item in &mut input {
        if item["type"] == "localImage" {
            if let Some(map) = item.as_object_mut() { map.remove("width"); map.remove("height"); }
        }
    }
    canonical_request_sha256(&serde_json::json!({
        "origin": origin,
        "input": input,
    }))
}

pub(crate) fn next_revision(current: u64) -> anyhow::Result<u64> {
    if current >= MAX_SAFE_SEQUENCE {
        anyhow::bail!("user-input revision exhausted the JSON-safe integer range");
    }
    Ok(current + 1)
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
    mod enqueue_contention;
    use serde_json::json;

    use super::*;

    #[test]
    fn image_edit_releases_the_queue_before_waiting_for_its_binding() {
        use crate::config::instance::{scoped_test_selection, Selection};
        let root = std::env::temp_dir().join(format!("input-binding-{}", Uuid::new_v4()));
        let _instance = scoped_test_selection(Selection::Custom(root.join("instance")));
        let repo = std::rc::Rc::new(UserInputRepository::open(root.join("inputs")).unwrap());
        let dir = runtime_dir().unwrap().join("owner-image-forward");
        crate::management::client_tokens::ensure_private_dir(&dir).unwrap();
        let mut images = rusqlite::Connection::open(dir.join("images.sqlite3")).unwrap();
        images.pragma_update(None, "journal_mode", "WAL").unwrap();
        let path = root.join("fixture.gif");
        fs::write(&path, b"GIF89aone").unwrap();
        let mut params = UserInputSubmitParams {
            client_user_message_id: "image".into(),
            origin: UserInputOrigin { kind: UserInputOriginKind::Other, client_id: "client".into() },
            strategy: UserInputStrategy::Queue, input: vec![json!({"type":"localImage","path":path})],
            expected_turn_id: None, join_delegation: None, interrupt_send: None,
        };
        super::super::owner_images::stage(&mut images, "sender", "image",
            &input_identity_sha256(&params).unwrap(), &["project".into()], &params.input).unwrap();
        repo.register_identity_and_images("sender", &params, true, || Ok(None)).unwrap();
        let QueueEnqueueDecision::Queued(item) = repo.enqueue("sender", "thread", "request", &params).unwrap()
            else { panic!("expected queue item") };
        let mut edit = params.input.clone();
        edit.push(json!({"type":"text","text":"edited"}));
        params.input = vec![json!({"type":"text","text":"unrelated"})];
        hold_dependency(repo.clone(), images, params);
        let updated = repo.update("sender", &item.queue_id, item.revision, edit).unwrap().unwrap();
        assert_eq!(updated.revision, item.revision + 1);
        assert_eq!(repo.list("other").unwrap().1.len(), 1);
        assert!(repo.owner_instruction_delivery("sender", "image").unwrap().unwrap().owner_image_merge.is_some());
    }

    #[test]
    fn selected_input_repository_follows_switches_and_reuses_each_instance() {
        use crate::config::instance::{scoped_test_selection, Selection};
        let _home = crate::config::paths::test_home_env_lock();
        // A default-instance worker can reach the queue before the HTTP fixture.
        let default = std::thread::spawn(user_input_repository).join().unwrap().unwrap();
        let base = std::env::temp_dir().join(format!("input-switch-{}", Uuid::new_v4()));
        {
            let _first = scoped_test_selection(Selection::Custom(base.join("first")));
            let first = user_input_repository().unwrap();
            assert!(!std::ptr::eq(first, default));
            assert_eq!(first.db.path(), runtime_dir().unwrap().join("management-v2").join(sql::DATABASE_FILE));
            assert_eq!(first.ask_store().dir(), runtime_dir().unwrap().join("asks"));
            {
                let _second = scoped_test_selection(Selection::Custom(base.join("second")));
                let second = user_input_repository().unwrap();
                assert!(!std::ptr::eq(first, second));
                assert_eq!(second.db.path(), runtime_dir().unwrap().join("management-v2").join(sql::DATABASE_FILE));
                assert!(std::ptr::eq(second, user_input_repository().unwrap()));
            }
            assert!(std::ptr::eq(first, user_input_repository().unwrap()));
        }
        assert!(std::ptr::eq(default, user_input_repository().unwrap()));
    }

    #[test]
    fn selected_input_repository_ignores_another_instances_unfinished_ask_store() {
        use crate::config::instance::{scoped_test_selection, Selection};
        let base = std::env::temp_dir().join(format!("input-concurrent-{}", Uuid::new_v4()));
        let selection = Selection::Custom(base.join("opening"));
        let _instance = scoped_test_selection(selection.clone());
        let opening = user_input_repository().unwrap();
        // Hold the other instance precisely between file creation and schema
        // installation. No scheduler race or writes to the default home.
        let path = opening.root.join(super::super::hot_store::DATABASE_FILE);
        assert!(!path.exists());
        let db = rusqlite::Connection::open(path).unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
        let session = "cutex.input-isolation";
        std::thread::spawn(move || {
            let _other = scoped_test_selection(Selection::Custom(base.join("submitting")));
            let submitting = user_input_repository().unwrap();
            let result = submitting.enqueue(session, "thread", "request", &params("private")).unwrap();
            assert!(matches!(result, QueueEnqueueDecision::Queued(_)));
            assert!(!std::ptr::eq(opening, submitting));
            assert_eq!(submitting.list(session).unwrap().1.len(), 1);
            let _same = scoped_test_selection(selection);
            assert!(std::ptr::eq(opening, user_input_repository().unwrap()));
        }).join().unwrap();
        assert!(opening.sessions_with_queued_items().unwrap().is_empty());
    }

    #[test]
    fn first_identity_owns_snapshot_authority_across_replays_and_restart() {
        let root=std::env::temp_dir().join(format!("image-admission-{}",Uuid::new_v4()));
        let repo=UserInputRepository::open(&root).unwrap();
        let mut input=UserInputSubmitParams {
            client_user_message_id:"m".into(),origin:UserInputOrigin{kind:UserInputOriginKind::Android,client_id:"client".into()},
            strategy:UserInputStrategy::Auto,input:vec![json!({"type":"text","text":"input"})],expected_turn_id:None,join_delegation:None,interrupt_send:None,
        };
        repo.register_identity_and_images("session",&input,false,||Ok(None)).unwrap();
        repo.register_identity_and_images("session",&input,true,||panic!("duplicate registration")).unwrap();
        assert!(!repo.owner_instruction_delivery("session","m").unwrap().unwrap().owner_image_source);
        input.client_user_message_id="owner".into();
        repo.register_identity_and_images("session",&input,true,||Ok(None)).unwrap();
        drop(repo);
        let repo=UserInputRepository::open(&root).unwrap();
        assert!(repo.owner_instruction_delivery("session","owner").unwrap().unwrap().owner_image_source);
        drop(repo);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn admitted_local_image_sizes_survive_missing_files_and_identity_retries() {
        let root = std::env::temp_dir().join(format!("image-admission-{}", Uuid::new_v4()));
        fs::create_dir_all(&root).unwrap();
        let path = root.join("owner.png");
        let png = [137,80,78,71,13,10,26,10,0,0,0,13,73,72,68,82,0,0,0,1,0,0,0,1,8,6,0,0,0,31,21,196,137];
        fs::write(&path, png).unwrap();
        let request = json!({"clientUserMessageId":"image-admission", "origin":{"kind":"other","clientId":"desktop"},
            "strategy":"queue", "input":[{"type":"localImage","path":path},
                {"type":"localImage","path":root.join("missing")},
                {"type":"text","text":"look"}]});
        let admitted = parse_user_input_submit_params(&request).unwrap();
        assert_eq!((admitted.input[0]["width"].as_u64(), admitted.input[0]["height"].as_u64()), (Some(1), Some(1)));
        assert!(admitted.input[1].get("width").is_none());
        let repo_path = root.join("repository");
        let repo = UserInputRepository::open(&repo_path).unwrap();
        repo.enqueue("s", "thread", "request", &admitted).unwrap();
        fs::remove_file(&path).unwrap();
        let retry = parse_user_input_submit_params(&request).unwrap();
        assert!(retry.input[0].get("width").is_none());
        assert_eq!(input_identity_sha256(&admitted).unwrap(), input_identity_sha256(&retry).unwrap());
        assert!(matches!(repo.enqueue("s", "thread", "retry", &retry).unwrap(), QueueEnqueueDecision::Deduplicated(_)));
        drop(repo);
        let reopened = UserInputRepository::open(&repo_path).unwrap();
        let (_, items) = reopened.list("s").unwrap();
        assert_eq!(items[0].input[0]["width"], 1);
        assert_eq!(items[0].input[0]["height"], 1);
        assert!(items[0].input[1].get("width").is_none());
        drop(reopened);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn explicit_join_parser_requires_complete_identity_and_auto_strategy() {
        let mut params = serde_json::json!({"clientUserMessageId":"owner", "origin":{"kind":"other","clientId":"desktop"}, "strategy":"auto", "input":[{"type":"text","text":"shared"}],
            "joinDelegation":{"askId":"ask-a","attempt":1,"expectedTurnId":"turn-a","runtimeGeneration":7}});
        assert!(parse_user_input_submit_params(&params).unwrap().join_delegation.is_some());
        params["strategy"] = serde_json::json!("queue");
        assert!(parse_user_input_submit_params(&params).is_err());
        params["strategy"] = serde_json::json!("auto");
        params["expectedTurnId"] = serde_json::json!("other-turn");
        assert!(parse_user_input_submit_params(&params).is_err());
        params.as_object_mut().unwrap().remove("expectedTurnId");
        for bad in [serde_json::json!(null), serde_json::json!({}), serde_json::json!({"askId":"ask-a","attempt":0,"expectedTurnId":"turn-a","runtimeGeneration":7}), serde_json::json!({"askId":"ask-a","attempt":1,"expectedTurnId":"turn-a","runtimeGeneration":9007199254740992_u64})] {
            params["joinDelegation"] = bad;
            assert!(parse_user_input_submit_params(&params).is_err());
        }
    }

    #[test]
    fn identities_expire_only_after_thirty_days_and_resolved_delivery() {
        let now = Utc::now();
        let mut store = UserInputStateStore::default();
        let state = store.sessions.entry("s".into()).or_default();
        for (id, days, delivery) in [
            ("old", 31, None), ("recent", 29, None),
            ("unknown", 40, Some(InputDelivery::Unknown { thread_id: "t".into(), since: now.to_rfc3339() })),
            ("accepted", 40, Some(InputDelivery::Accepted { thread_id: "t".into(), turn_id: None, accepted_at: now.to_rfc3339() })),
        ] {
            state.identities.insert(id.into(), ClientInputIdentity { canonical_sha256: "hash".into(), first_seen_at: (now - chrono::Duration::days(days)).to_rfc3339(), delivery, stop_steer: None, owner_instruction_token:None, owner_instruction_owner:None, owner_image_source:false, owner_image_merge:None });
        }
        prune_identities(&mut store, now);
        let identities = &store.sessions["s"].identities;
        assert!(!identities.contains_key("old"));
        for id in ["recent", "unknown", "accepted"] { assert!(identities.contains_key(id)); }
    }

    fn params(text: &str) -> UserInputSubmitParams {
        parse_user_input_submit_params(&json!({
            "clientUserMessageId": "client-message-1",
            "origin": { "kind": "android", "clientId": "device-1" },
            "strategy": "queue",
            "input": [{ "type": "text", "text": text, "text_elements": [] }]
        }))
        .expect("valid params")
    }

    #[test]
    fn owner_queue_retry_is_durable_bounded_and_skips_backoff_items() {
        let root = std::env::temp_dir().join(format!("cutex-owner-queue-retry-{}", Uuid::new_v4()));
        let mut repo = UserInputRepository::open(&root).unwrap();
        let session = "session";
        let first = params("first");
        let message = &first.client_user_message_id;
        let QueueEnqueueDecision::Queued(item) = repo.enqueue(session, "thread", "req-a", &first).unwrap()
            else { panic!("first item missing") };
        let mut next = params("next");
        next.client_user_message_id = "next".into();
        repo.enqueue(session, "thread", "req-b", &next).unwrap();
        for seconds in QUEUE_RETRY_DELAYS {
            let sending = InputDelivery::Sending { thread_id: "thread".into(), since: Utc::now().to_rfc3339() };
            assert!(repo.set_delivery(session, message, None, Some(sending.clone())).unwrap());
            let started = Utc::now();
            assert!(repo.fail_queued_delivery(session, message, &sending, false).unwrap());
            let deadline = repo.next_queue_retry(session).unwrap().unwrap();
            assert!(deadline >= started + chrono::Duration::seconds(seconds));
            drop(repo);
            repo = UserInputRepository::open(&root).unwrap();
            assert_eq!(repo.next_flushable(session, false).unwrap().unwrap().2.client_user_message_id, "next");
            let held = repo.list_admission(session).unwrap().3;
            assert_eq!(held.items[0].state, "held");
            let error = super::super::queue_order::check_send_hold(&repo, session, &item.queue_id).unwrap_err();
            assert_eq!(error.code, "queue_input_held");
            assert!(!error.retryable);
            assert_eq!(error.details["retryAt"], json!(deadline));
            repo.mutate_session(session, &[], true, |store| {
                store.sessions.get_mut(session).unwrap().items[0].retry.as_mut().unwrap().not_before = Utc::now();
                Ok(())
            }).unwrap();
            assert_eq!(repo.next_flushable(session, false).unwrap().unwrap().2.queue_id, item.queue_id);
            let waiting = repo.list_admission(session).unwrap().3;
            assert_eq!(waiting.items[0].state, "waiting");
            assert!(waiting.revision > held.revision);
            assert_eq!(repo.list_admission(session).unwrap().3.revision, waiting.revision);
        }
        let sending = InputDelivery::Sending { thread_id: "thread".into(), since: Utc::now().to_rfc3339() };
        assert!(repo.set_delivery(session, message, None, Some(sending.clone())).unwrap());
        assert!(repo.fail_queued_delivery(session, message, &sending, false).unwrap());
        assert!(repo.next_queue_retry(session).unwrap().is_none());
        assert!(!super::super::queue_order::check_send_hold(&repo, session, &item.queue_id).unwrap_err().retryable);
        repo.rearm_failed_input(session, message).unwrap();
        assert_eq!(repo.next_flushable(session, false).unwrap().unwrap().2.queue_id, item.queue_id);
        drop(repo);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn idle_owner_image_ignores_authority_fence_and_retries_unverified_views() {
        let root = std::env::temp_dir().join(format!("cutex-idle-image-retry-{}", Uuid::new_v4()));
        let session = format!("cutex.idle-image-retry-{}", Uuid::new_v4());
        let repository = UserInputRepository::open(&root).unwrap();
        let mut input = params("");
        input.input = vec![json!({"type":"localImage","path":"/fixture/owner.png"})];
        let QueueEnqueueDecision::Queued(item) = repository.enqueue(&session, "thread", "request", &input).unwrap() else { panic!("new image") };
        // A no-op on an empty AskStore creates no metadata. Persist a
        // sequence change without introducing a lease, pause or queue item.
        repository.ask_store().with_state(|state| state.next_seq += 1).unwrap();
        let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
        // r274 decision 1 (051): the admission projection is computed without
        // the host fence, so a held fence no longer defers it (it used to be
        // `Deferred` here and retried with backoff).
        {
            let _fence = roster.lock_mutations().unwrap();
            let (_, items, _, _) = repository.list_admission(&session).unwrap();
            assert_eq!(items.len(), 1);
        }
        let fence = roster.lock_mutations().unwrap();
        assert!(repository.owner_may_start(&session, Some(&item.queue_id)).unwrap());
        drop(fence);
        let _ = super::super::admission::take_change(&session);
        let db = rusqlite::Connection::open(root.join("asks/management-state.sqlite3")).unwrap();
        assert_eq!(db.execute("UPDATE hot_store_meta SET verified=0 WHERE store='asks' AND verified=1", []).unwrap(), 1);
        assert_eq!(repository.owner_start(&session, Some(&item.queue_id)).unwrap(), OwnerStart::Deferred);
        assert_eq!(db.execute("UPDATE hot_store_meta SET verified=1 WHERE store='asks' AND verified=0", []).unwrap(), 1);
        drop(db);
        std::thread::sleep(std::time::Duration::from_millis(1100));
        assert!(super::super::admission::take_change(&session), "deferred idle image lost its only admission wake");
        assert!(repository.owner_may_start(&session, Some(&item.queue_id)).unwrap());
        assert_eq!(repository.list(&session).unwrap().1.len(), 1);
        drop(repository);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn queue_list_noop_preserves_receipts_and_skipped_eligibility_without_rewriting() {
        let root = std::env::temp_dir().join(format!("cutex-v2-list-noop-{}", Uuid::new_v4()));
        let session = format!("list-noop-{}", Uuid::new_v4());
        let repository = UserInputRepository::open(&root).unwrap();
        let input = params("owner");
        repository.enqueue(&session, "thread", "request", &input).unwrap();
        let sending = InputDelivery::Sending { thread_id: "thread".into(), since: "t".into() };
        assert!(repository.set_delivery(&session, &input.client_user_message_id, None, Some(sending.clone())).unwrap());
        repository.ask_store().with_state(|state| {
            let mut new = crate::asks::store::tests::new_ask("returned", "result");
            new.requester = crate::asks::model::Requester::Agent { cutex_session_id: session.clone(), name: None };
            let ask = state.create_ask(new, Utc::now()).unwrap().0;
            crate::asks::delivery::record_answer_delivery(state, &ask, "answer", Utc::now());
        }).unwrap();
        let first = repository.list_admission(&session).unwrap();
        assert_eq!(first.1[0].delivery.as_deref(), Some("sending"));
        assert!(first.3.next_step[0].eligible);
        let path = root.join("owner-input.sqlite3");
        let stamp = repository.db.read(|tx| tx.head(crate::store::spec("user-input"))).unwrap();
        let bytes = fs::read(&path).unwrap();
        let stored = repository.dump();
        assert!(!stored.sessions[&session].admission.snapshot.next_step[0].eligible, "eligibility is intentionally not persisted");
        let cache_competitor = crate::asks::store::AskStore::at(root.join("cache-competitor"));
        cache_competitor.with_state(|state| { state.wait_cancel.insert("fixture".into(), 1); }).unwrap();
        for _ in 0..4 {
            // Deterministically reproduce parallel tests using another ask
            // store. Its read evicts the single-slot AskStore cache, so the
            // next list may legitimately publish admission invalidations
            // while reloading asks. Those are not user-input state writes.
            cache_competitor.snapshot().unwrap();
            assert_eq!(repository.list_admission(&session).unwrap(), first);
        }
        assert_eq!(repository.db.read(|tx| tx.head(crate::store::spec("user-input"))).unwrap(), stamp);
        assert_eq!(fs::read(&path).unwrap(), bytes);
        let reopened = UserInputRepository::open(&root).unwrap();
        assert_eq!(reopened.register_identity(&session, &input).unwrap(), ClientIdentityDecision::Existing);
        assert_eq!(reopened.delivery(&session, &input.client_user_message_id).unwrap(), Some(sending));
        assert!(!reopened.set_delivery(&session, &input.client_user_message_id, None, None).unwrap(), "queue reads preserve the C-010 reservation");
        drop(repository);
        drop(reopened);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn queue_list_persists_changed_admission_and_preserves_other_sessions() {
        let root = std::env::temp_dir().join(format!("cutex-v2-list-change-{}", Uuid::new_v4()));
        let session = format!("list-change-{}", Uuid::new_v4());
        let repository = UserInputRepository::open(&root).unwrap();
        repository.enqueue(&session, "thread", "request", &params("owner")).unwrap();
        let initial = repository.list_admission(&session).unwrap();
        // A separately opened repository models another writer using the same
        // file lock. Its freshly stored receipt must survive admission sync.
        let other = UserInputRepository::open(&root).unwrap();
        other.register_identity("unrelated-session", &params("other")).unwrap();
        let path = root.join("owner-input.sqlite3");
        let other_before = serde_json::to_vec(&repository.dump().sessions["unrelated-session"]).unwrap();
        repository.ask_store().with_state(|state| {
            crate::asks::control::owner_stop(state, &session, Utc::now());
        }).unwrap();
        let before = repository.dump().sessions[&session].admission.snapshot.clone();
        assert!(before.ridealongs_held.is_none(), "ask sync persists numbered order, not full presentation");
        let _ = super::super::admission::take_change(&session);
        let changed = repository.list_admission(&session).unwrap();
        assert_eq!(changed.0, initial.0);
        assert_eq!(changed.3.order_revision, initial.3.order_revision);
        assert!(changed.3.revision > before.revision);
        assert_eq!(changed.3.ridealongs_held.as_deref(), Some("ownerStop"));
        assert!(super::super::admission::take_change(&session));
        let persisted = repository.dump();
        assert_eq!(persisted.sessions[&session].admission.snapshot, changed.3);
        assert_eq!(serde_json::to_vec(&persisted.sessions["unrelated-session"]).unwrap(), other_before);
        let stamp = repository.db.read(|tx| tx.head(crate::store::spec("user-input"))).unwrap();
        assert_eq!(other.list_admission(&session).unwrap(), changed);
        // A cache reload may publish an advisory admission invalidation;
        // persistent state/revision must nevertheless remain unchanged.
        assert_eq!(repository.db.read(|tx| tx.head(crate::store::spec("user-input"))).unwrap(), stamp);
        drop(repository);
        drop(other);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn admission_reads_leave_store_bytes_mtime_and_revision_unchanged() {
        let root = std::env::temp_dir().join(format!("cutex-v2-admission-read-{}", Uuid::new_v4()));
        let repository = UserInputRepository::open(&root).unwrap();
        let session = "admission-read";
        repository.enqueue(session, "thread", "request", &params("owner")).unwrap();
        let asks = repository.ask_store();
        asks.with_state(|state| {
            let mut ask = crate::asks::store::tests::new_ask("ask", "pending ask");
            ask.target_cutex_session_id = session.into();
            state.create_ask(ask, Utc::now()).unwrap();
        }).unwrap();
        let initial = repository.list_admission(session).unwrap().3;
        assert_eq!(initial.items.len(), 2);
        let path = root.join("owner-input.sqlite3");
        // Pin an old mtime so even a fast redundant atomic rewrite is visible.
        let modified = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1);
        fs::OpenOptions::new().write(true).open(&path).unwrap()
            .set_times(fs::FileTimes::new().set_modified(modified)).unwrap();
        let bytes = fs::read(&path).unwrap();
        let snapshot = asks.snapshot().unwrap();
        for _ in 0..4 {
            assert_eq!(repository.admission_with_state(session, &snapshot).unwrap(), initial);
            assert_eq!(repository.list_admission(session).unwrap().3, initial);
            assert_eq!(fs::read(&path).unwrap(), bytes);
            assert_eq!(fs::metadata(&path).unwrap().modified().unwrap(), modified);
        }
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn numbered_admission_preserves_order_and_continuation_without_ridealongs() {
        use crate::asks::model::{ExecutionState, Requester, ResumeReason, ResumeRecord};
        let root = std::env::temp_dir().join(format!("cutex-v2-numbered-admission-{}", Uuid::new_v4()));
        let repository = UserInputRepository::open(&root).unwrap();
        let session = "numbered-admission";
        repository.enqueue(session, "thread", "request", &params("owner")).unwrap();
        let asks = repository.ask_store();
        let resumed = asks.with_state(|state| {
            let now = Utc::now();
            let mut ordinary = crate::asks::store::tests::new_ask("ordinary", "ordinary ask");
            ordinary.target_cutex_session_id = session.into();
            state.create_ask(ordinary, now).unwrap();
            let mut continuation = crate::asks::store::tests::new_ask("continuation", "continued ask");
            continuation.target_cutex_session_id = session.into();
            let id = state.create_ask(continuation, now).unwrap().0.ask_id;
            let ask = state.asks.get_mut(&id).unwrap();
            ask.execution = ExecutionState::Running;
            ask.resume = Some(ResumeRecord {
                reason: ResumeReason::Resumed, since: now.to_rfc3339(), from_attempt: 0,
                jobs: Vec::new(), by: None, note: None,
            });
            let mut returned = crate::asks::store::tests::new_ask("returned", "returned result");
            returned.requester = Requester::Agent { cutex_session_id: session.into(), name: None };
            let returned = state.create_ask(returned, now).unwrap().0;
            crate::asks::delivery::record_answer_delivery(state, &returned, "answer", now).unwrap();
            id
        }).unwrap();
        let full = repository.list_admission(session).unwrap().3;
        assert_eq!(full.items[0].id, resumed);
        assert_eq!(full.items.len(), 3);
        assert_eq!(full.next_step.len(), 1);
        let path = root.join("owner-input.sqlite3");
        let bytes = fs::read(&path).unwrap();
        let snapshot = asks.snapshot().unwrap();
        let numbered = repository.numbered_admission_with_state(session, &snapshot).unwrap();
        assert_eq!(numbered.items, full.items);
        assert_eq!(numbered.revision, full.revision);
        assert!(numbered.next_step.is_empty());
        assert!(numbered.current_turn.is_none());
        assert_eq!(fs::read(&path).unwrap(), bytes);
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn leased_requester_results_follow_the_busy_wait() {
        let root = std::env::temp_dir().join(format!("cutex-v2-leased-results-{}", Uuid::new_v4()));
        let repository = UserInputRepository::open(&root).unwrap();
        let session = format!("leased-results-{}", Uuid::new_v4());
        let created = Utc::now() - chrono::Duration::hours(1);
        repository.ask_store().with_state(|state| {
            let mut ask = crate::asks::store::tests::new_ask("leased", "leased result");
            ask.requester = crate::asks::model::Requester::Agent { cutex_session_id: session.clone(), name: None };
            let ask = state.create_ask(ask, created).unwrap().0;
            crate::asks::delivery::record_answer_delivery(state, &ask, "answer", created).unwrap();
        }).unwrap();
        let free = repository.list_admission(&session).unwrap().3;
        assert_eq!(free.next_step.len(), 1);
        let expected = super::super::admission::timing(&free.next_step[0].enqueued_at, false);
        assert_eq!((free.next_step[0].timing.clone(), free.next_step[0].next_step_at.clone()), expected);
        // A delegation event started the running turn: asks::returns sends
        // the result beside that lease at the next step after the same busy
        // wait (an owner requester agent, 2026-10-12), so the snapshot shows the same rows.
        repository.ask_store().with_state(|state| {
            state.leases.insert(session.clone(), crate::asks::model::AdmissionLease {
                cutex_session_id: session.clone(),
                holder: crate::asks::model::LeaseHolder::Event { event_id: "aev-test".into() },
                native_message_id: "cutex-ask-event-test".into(),
                runtime_generation: 1,
                turn_id: Some("turn-1".into()),
                since: Utc::now().to_rfc3339(),
            });
        }).unwrap();
        let leased = repository.list_admission(&session).unwrap().3;
        assert_eq!((leased.next_step[0].timing.clone(), leased.next_step[0].next_step_at.clone()), expected);
        // Sent at the next step: `nextStep` since it was sent.
        let sent = repository.ask_store().with_state(|state| {
            let id = crate::asks::delivery::coalesce_into_event(state, &session, &format!("{}-test", crate::asks::returns::NEXT_STEP_EVENT_PREFIX), Utc::now()).unwrap();
            state.events[&id].created_at.clone()
        }).unwrap();
        let sent_rows = repository.list_admission(&session).unwrap().3;
        assert_eq!((sent_rows.next_step[0].timing.as_str(), sent_rows.next_step[0].next_step_at.as_deref()), ("nextStep", Some(sent.as_str())));
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn move_cas_ignores_ridealong_and_turn_snapshot_changes() {
        let root = std::env::temp_dir().join(format!("cutex-v2-order-cas-{}", Uuid::new_v4()));
        let repository = UserInputRepository::open(&root).unwrap();
        let session = format!("order-cas-{}", Uuid::new_v4());
        let QueueEnqueueDecision::Queued(owner) = repository.enqueue(&session, "thread", "owner", &params("owner")).unwrap() else {
            panic!("queued owner");
        };
        let initial = repository.list_admission(&session).unwrap().3;
        repository.ask_store().with_state(|state| {
            let now = Utc::now();
            let mut returned = crate::asks::store::tests::new_ask("returned", "returned result");
            returned.requester = crate::asks::model::Requester::Agent { cutex_session_id: session.clone(), name: None };
            let returned = state.create_ask(returned, now).unwrap().0;
            crate::asks::delivery::record_answer_delivery(state, &returned, "answer", now).unwrap();
        }).unwrap();
        let returned = repository.list_admission(&session).unwrap().3;
        assert_eq!(returned.next_step.len(), 1);
        // The ride-along names its delegation (title), not the generic kind.
        assert_eq!(returned.next_step[0].label.as_deref(), Some("returned result"));
        assert!(returned.revision > initial.revision);
        assert_eq!(returned.order_revision, initial.order_revision);
        repository.mutate(|store| {
            let snapshot = &mut store.sessions.get_mut(&session).unwrap().admission.snapshot;
            snapshot.next_step[0].timing = if returned.next_step[0].timing == "afterTurn" { "nextStep" } else { "afterTurn" }.into();
            snapshot.current_turn = Some(super::super::admission::AdmissionCurrentTurn { kind: "owner".into(), ask_id: None });
            snapshot.revision = next_revision(snapshot.revision)?;
            Ok(())
        }).unwrap();
        let (moved, _, _, changed) = repository.move_admission_item(&session, &owner.queue_id,
            initial.order_revision, None, true).unwrap();
        assert!(!changed);
        assert!(moved.revision > returned.revision);
        assert_eq!(moved.order_revision, initial.order_revision);
        assert!(moved.current_turn.is_none());
        assert_eq!(moved.next_step[0].timing, returned.next_step[0].timing);
        let mut second = params("second");
        second.client_user_message_id = "second-owner".into();
        repository.enqueue(&session, "thread", "second-owner", &second).unwrap();
        let error = repository.move_admission_item(&session, &owner.queue_id,
            initial.order_revision, None, true).unwrap_err();
        assert!(error.downcast_ref::<QueueRevisionConflict>().is_some());
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn admission_poll_interest_tracks_owner_queue_and_online_presence() {
        let root = std::env::temp_dir().join(format!("cutex-admission-interest-{}", Uuid::new_v4()));
        let repository = UserInputRepository::open(&root).unwrap();
        let session = format!("interest-{}", Uuid::new_v4());
        assert!(!repository.needs_admission_poll().unwrap());
        repository.enqueue(&session, "thread", "owner", &params("owner")).unwrap();
        let owner = repository.list(&session).unwrap().1.remove(0);
        assert!(repository.needs_admission_poll().unwrap());
        repository.remove(&session, &owner.queue_id, owner.revision).unwrap();
        assert!(!repository.needs_admission_poll().unwrap());
        let asks = repository.ask_store();
        asks.with_state(|state| { state.presence.insert(session.clone(), crate::asks::store::Presence { online: true, ..Default::default() }); }).unwrap();
        assert!(repository.needs_admission_poll().unwrap());
        asks.with_state(|state| { state.presence.get_mut(&session).unwrap().online = false; }).unwrap();
        assert!(!repository.needs_admission_poll().unwrap());
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn admission_terminal_keys_are_removed_without_touching_other_sessions() {
        const CHILD: &str = "CUTEX_ADMISSION_TERMINAL_KEYS_TEST_CHILD";
        if crate::config::env::var_os(CHILD).is_none() {
            let parent = PathBuf::from(crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").expect("private test home"));
            let home = parent.join(format!("admission-terminal-keys-{}", Uuid::new_v4()));
            fs::create_dir_all(&home).unwrap();
            fs::write(home.join(".cutex-test-private-home"), b"admission terminal keys test\n").unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "management::v2::user_input::tests::admission_terminal_keys_are_removed_without_touching_other_sessions", "--nocapture"])
                .env("HOME", &home).env_remove("TETHYS_UNE_TEST_PRIVATE_HOME").env("CUTEX_TEST_PRIVATE_HOME", &home).env_remove(crate::config::env::current_name(CHILD).as_ref()).env(CHILD, "1")
                .status().unwrap();
            fs::remove_dir_all(home).unwrap();
            assert!(status.success(), "isolated admission terminal keys test failed");
            return;
        }

        use crate::asks::model::{CloseOutcome, ExecutionState, Hold, PausedBy};
        let root = std::env::temp_dir().join(format!("cutex-v2-admission-cleanup-{}", Uuid::new_v4()));
        let repository = UserInputRepository::open(&root).unwrap();
        let active_id = format!("admission-changing-{}", Uuid::new_v4());
        let untouched_id = format!("admission-unchanged-{}", Uuid::new_v4());
        let active = active_id.as_str();
        let untouched = untouched_id.as_str();
        let QueueEnqueueDecision::Queued(owner) = repository.enqueue(active, "thread", "owner", &params("owner")).unwrap() else {
            panic!("queued owner");
        };
        repository.enqueue(untouched, "other-thread", "other-owner", &params("other owner")).unwrap();
        let asks = repository.ask_store();
        // Resolve the host before the writer transaction in this standalone fixture.
        let _ = crate::platform::host::current_host_name();
        let ask_id = asks.with_state(|state| {
            let mut ask = crate::asks::store::tests::new_ask("changing", "changing ask");
            ask.target_cutex_session_id = active.into();
            let id = state.create_ask(ask, Utc::now()).unwrap().0.ask_id;
            let mut other = crate::asks::store::tests::new_ask("untouched", "untouched ask");
            other.target_cutex_session_id = untouched.into();
            state.create_ask(other, Utc::now()).unwrap();
            id
        }).unwrap();
        let before = repository.list_admission(active).unwrap().3;
        let stable = repository.list_admission(untouched).unwrap().3;
        let read_store = || serde_json::to_value(repository.dump()).unwrap();
        let untouched_before = read_store()["sessions"][untouched].clone();
        assert_eq!(read_store()["sessions"][active]["admission"]["keys"].as_object().unwrap().len(), 2);
        crate::management::v2::admission::take_change(untouched);
        asks.with_state(|state| {
            state.update_ask(&ask_id, Utc::now(), |ask| ask.hold = Some(Hold::Paused { by: PausedBy::Owner }));
        }).unwrap();
        assert!(repository.admission(active).unwrap().revision > before.revision);
        assert_eq!(read_store()["sessions"][untouched], untouched_before);
        assert_eq!(repository.admission(untouched).unwrap(), stable);
        assert!(!crate::management::v2::admission::take_change(untouched));
        asks.with_state(|state| {
            state.update_ask(&ask_id, Utc::now(), |ask| {
                ask.execution = ExecutionState::Cancelled;
                ask.closed = Some(CloseOutcome::Cancelled);
            });
        }).unwrap();
        assert_eq!(read_store()["sessions"][active]["admission"]["keys"].as_object().unwrap().len(), 1);
        repository.remove(active, &owner.queue_id, owner.revision).unwrap();
        assert_eq!(read_store()["sessions"][active]["admission"]["keys"].as_object().unwrap().len(), 0);
        assert_eq!(read_store()["sessions"][untouched], untouched_before);
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn parser_preserves_native_inputs_and_rejects_unknown_types() {
        let parsed = params("hello");
        assert_eq!(parsed.origin.kind, UserInputOriginKind::Android);
        assert_eq!(parsed.input[0]["text_elements"], json!([]));
        assert!(parse_user_input_submit_params(&json!({
            "clientUserMessageId": "message-1",
            "origin": { "kind": "android", "clientId": "device-1" },
            "strategy": "auto",
            "input": [{ "type": "future" }]
        }))
        .is_err());
    }

    #[test]
    fn queue_revisions_and_client_identity_are_durable() {
        let root = std::env::temp_dir().join(format!("cutex-v2-user-input-{}", Uuid::new_v4()));
        let repository = UserInputRepository::open(&root).expect("open repository");
        let first = repository
            .enqueue("session-1", "thread-1", "request-1", &params("hello"))
            .expect("enqueue");
        let QueueEnqueueDecision::Queued(first) = first else {
            panic!("expected queued item");
        };
        assert_eq!(first.revision, 1);
        assert_eq!(repository.list("session-1").expect("list").0, 1);
        assert!(matches!(
            repository
                .enqueue("session-1", "thread-1", "request-2", &params("hello"))
                .expect("dedupe"),
            QueueEnqueueDecision::Deduplicated(_)
        ));
        assert_eq!(
            repository
                .enqueue("session-1", "thread-1", "request-3", &params("changed"))
                .expect("conflict"),
            QueueEnqueueDecision::ClientMessageConflict
        );
        let updated = repository
            .update(
                "session-1",
                &first.queue_id,
                1,
                vec![json!({ "type": "text", "text": "updated", "text_elements": [] })],
            )
            .expect("update")
            .expect("queue item");
        assert_eq!(updated.revision, 2);
        let removed = repository
            .remove("session-1", &first.queue_id, 2)
            .expect("remove")
            .expect("removed item");
        assert_eq!(removed.revision, 3);
        assert_eq!(repository.list("session-1").expect("empty list").0, 3);
        drop(repository);
        fs::remove_dir_all(root).expect("remove repository");
    }

    fn params_with_id(id: &str, text: &str) -> UserInputSubmitParams {
        let mut parsed = params(text);
        parsed.client_user_message_id = id.to_string();
        parsed
    }

    #[test]
    fn queue_pause_is_durable_holds_auto_flush_and_clears_when_emptied() {
        let root = std::env::temp_dir().join(format!("cutex-v2-queue-pause-{}", Uuid::new_v4()));
        let repository = UserInputRepository::open(&root).expect("open repository");
        // An empty queue has nothing to hold back.
        assert_eq!(
            repository.pause("session-1", "interrupted", None).expect("pause empty"),
            QueuePauseDecision::Empty { revision: 0 }
        );
        let QueueEnqueueDecision::Queued(first) = repository
            .enqueue("session-1", "thread-1", "request-1", &params_with_id("m-1", "one"))
            .expect("enqueue first")
        else {
            panic!("expected queued item");
        };
        let QueueEnqueueDecision::Queued(second) = repository
            .enqueue("session-1", "thread-1", "request-2", &params_with_id("m-2", "two"))
            .expect("enqueue second")
        else {
            panic!("expected queued item");
        };
        let QueuePauseDecision::Paused { pause, revision } = repository
            .pause("session-1", "interrupted", Some("turn-1".into()))
            .expect("pause")
        else {
            panic!("expected a new pause");
        };
        assert_eq!(pause.reason, "interrupted");
        assert_eq!(pause.turn_id.as_deref(), Some("turn-1"));
        assert_eq!(revision, 3);
        assert!(matches!(
            repository.pause("session-1", "manual", None).expect("pause again"),
            QueuePauseDecision::AlreadyPaused { revision: 3, .. }
        ));

        // Durable: a fresh repository on the same root (daemon restart) still sees it.
        let reopened = UserInputRepository::open(&root).expect("reopen repository");
        assert_eq!(reopened.pause_state("session-1").expect("pause state"), Some(pause.clone()));
        // Auto flush is held; an explicit flush still takes the front item.
        assert!(reopened.next_flushable("session-1", false).expect("auto").is_none());
        assert_eq!(
            reopened.next_flushable("session-1", true).expect("explicit").map(|(_, _, item)| item.queue_id),
            Some(first.queue_id.clone())
        );
        // An offline submit marked bypass_pause goes through the pause.
        assert!(reopened.mark_bypass_pause("session-1", &second.queue_id).expect("mark"));
        let (_, _, next) = reopened
            .next_flushable("session-1", false)
            .expect("auto with bypass")
            .expect("bypass item");
        assert_eq!(next.queue_id, second.queue_id);
        assert!(next.bypass_pause);
        assert_eq!(serde_json::to_value(&next).expect("item json")["bypassPause"], json!(true));
        assert!(serde_json::to_value(&first).expect("item json").get("bypassPause").is_none());

        // Resume clears it once.
        let (cleared, revision) = reopened.resume("session-1").expect("resume").expect("was paused");
        assert_eq!(cleared, pause);
        assert_eq!(revision, 4);
        assert!(reopened.resume("session-1").expect("resume again").is_none());
        assert_eq!(
            reopened.next_flushable("session-1", false).expect("auto after resume").map(|(_, _, item)| item.queue_id),
            Some(first.queue_id.clone())
        );

        // Emptying a paused queue drops the pause.
        assert!(matches!(
            reopened.pause("session-1", "manual", None).expect("pause"),
            QueuePauseDecision::Paused { .. }
        ));
        reopened.remove("session-1", &first.queue_id, 1).expect("remove first");
        assert!(reopened.pause_state("session-1").expect("still paused").is_some());
        reopened.remove("session-1", &second.queue_id, 1).expect("remove second");
        assert!(reopened.pause_state("session-1").expect("emptied").is_none());
        drop(repository);
        drop(reopened);
        fs::remove_dir_all(root).expect("remove repository");
    }

    fn ask_lock_is_free(dir: &Path) -> bool {
        let lock = OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .open(dir.join("asks-v1.lock")).unwrap();
        let free = fs2::FileExt::try_lock_exclusive(&lock).is_ok();
        if free { fs2::FileExt::unlock(&lock).unwrap(); }
        free
    }

    #[test]
    fn move_recovery_projects_bus_without_blocking_writers_and_rechecks_asks() {
        use crate::config::instance::{scoped_test_selection, Selection};
        use super::super::admission::AdmissionRef;
        let root = std::env::temp_dir().join(format!("cutex-move-recovery-{}", Uuid::new_v4()));
        let _instance = scoped_test_selection(Selection::Custom(root.join("instance")));
        let asks = crate::asks::store::AskStore::at_runtime(&root);
        let queue = std::rc::Rc::new(asks.queue_repository().unwrap());
        let session = "target";
        let [first, second] = ["first", "second"].map(|id| {
            let QueueEnqueueDecision::Queued(item) =
                queue.enqueue(session, "thread", id, &params_with_id(id, id)).unwrap()
                else { panic!("expected queued input") };
            item.queue_id
        });
        let before = AdmissionRef::owner(first.clone());
        let order = queue.list_admission(session).unwrap().3.order_revision;
        let original = queue.list(session).unwrap();
        let mut attempts = 0;
        let result = queue.move_admission_item_with(session, &second, order, Some(&before), true, || {
            asks.with_state(|state| state.next_seq += 1)?;
            attempts += 1;
            if attempts == 3 {
                // Stop exactly at the recovery Bus read. Probe both locks
                // without waiting, then race recovery with an actual Ask write.
                let peer = queue.clone();
                ON_BUS_PROJECTION.set(Some(Box::new(move || {
                    let asks = peer.ask_store();
                    let ask_free = ask_lock_is_free(asks.dir());
                    let db = rusqlite::Connection::open(peer.db.path()).unwrap();
                    db.busy_timeout(std::time::Duration::ZERO).unwrap();
                    let owner_free = db.execute_batch("BEGIN IMMEDIATE; ROLLBACK").is_ok();
                    assert!(ask_free && owner_free,
                        "move recovery Bus read blocked writers: ask_free={ask_free} owner_free={owner_free}");
                    peer.enqueue("other", "thread", "other", &params_with_id("other", "other")).unwrap();
                    asks.with_state(|state| state.next_seq += 1).unwrap();
                })));
            }
            Ok(())
        });
        assert_eq!(attempts, 3);
        assert!(crate::asks::pause_admission::is_deferred(&result.unwrap_err()));
        assert_eq!(queue.list("other").unwrap().1.len(), 1);
        assert_eq!(queue.list(session).unwrap(), original);
        let (_, revision, items, changed) =
            queue.move_admission_item(session, &second, order, Some(&before), true).unwrap();
        assert!(changed);
        assert_eq!(revision, original.0 + 1);
        assert_eq!([&items[0].queue_id, &items[1].queue_id], [&second, &first]);
        drop(queue);
        // The process-wide Bus repository can retain the fixture database
        // until process exit. Windows refuses to unlink its open files.
        #[cfg(not(windows))]
        fs::remove_dir_all(root).unwrap();
    }

    /// r274 fix (051): `list_admission` used to wait for the
    /// user-input store lock inside `AskStore::inspect`, holding the ask
    /// SHARED lock the whole time, so a queued ask writer blocked every later
    /// reader behind it. The listing now waits without any ask lock.
    #[test]
    fn list_admission_waits_for_the_user_input_lock_without_the_ask_lock() {
        use crate::asks::store::tests::{new_ask, temp_store, TARGET};
        use std::time::Duration;
        let (asks, dir) = temp_store("list-no-ask-hold");
        asks.with_state(|s| { s.create_ask(new_ask("first", "first"), Utc::now()).unwrap(); }).unwrap();
        let holder = asks.queue_repository().unwrap();
        holder.clear_session(TARGET).unwrap(); // the listing must write
        let lister = asks.queue_repository().unwrap();
        {
            let (held_tx, held_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            std::thread::scope(|scope| {
                let (holder, lister) = (&holder, &lister);
                scope.spawn(move || holder.db.write(|_| {
                    held_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                    Ok(())
                }).unwrap());
                held_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                scope.spawn(move || done_tx.send(lister.list_admission(TARGET)).unwrap());
                let waited = done_rx.recv_timeout(Duration::from_millis(300)).is_err();
                let free = ask_lock_is_free(&dir);
                release_tx.send(()).unwrap();
                assert!(waited, "the listing must wait for the held user-input lock");
                assert!(free, "list_admission held the ask lock while waiting for the user-input lock");
                let (_, _, _, admission) = done_rx.recv_timeout(Duration::from_secs(10)).unwrap().unwrap();
                assert!(admission.items.iter().any(|item| item.kind == "ask"));
            });
        }
    }

    #[test]
    fn owner_interrupt_invalidates_an_in_flight_admission_projection() {
        use crate::asks::store::tests::{new_ask, temp_store, TARGET};
        let (asks, dir) = temp_store("list-owner-interrupt");
        let queue = asks.queue_repository().unwrap();
        let now = Utc::now();
        let id = asks.with_state(|state| {
            state.create_ask(new_ask("on-stop", "queued delegation"), now).unwrap().0.ask_id
        }).unwrap();
        let active = queue.list_admission(TARGET).unwrap().3;
        // Keep the last committed projection different from the prepared read
        // so that this reader would write it back without the CAS.
        queue.clear_session(TARGET).unwrap();
        let snapshot = asks.shared().unwrap();
        let prepared = queue.prepare_list_admission(TARGET, &snapshot).unwrap();

        std::thread::scope(|scope| {
            scope.spawn(|| asks.with_state(|state| {
                crate::asks::control::owner_stop(state, TARGET, now);
            }).unwrap()).join().unwrap();
        });

        assert!(queue.commit_list_admission(TARGET, prepared).unwrap().is_none());
        let stopped = queue.list_admission(TARGET).unwrap().3;
        assert_eq!(stopped.ridealongs_held.as_deref(), Some("ownerStop"));
        assert_eq!(stopped.items.len(), 1);
        assert_eq!(stopped.items[0].id, id);
        assert_eq!(stopped.items[0].position, active.items[0].position);
        assert_eq!(stopped.items[0].state, "paused");
        drop(queue);
        fs::remove_dir_all(dir).unwrap();
    }

    /// Ordering: a projection computed from an AskState snapshot older than
    /// the one an owner sync (`sync_asks`) already wrote is never committed.
    #[test]
    fn stale_ask_snapshot_never_replaces_a_newer_admission() {
        use crate::asks::store::tests::{new_ask, temp_store, TARGET};
        let (asks, _) = temp_store("list-stale-snapshot");
        let queue = asks.queue_repository().unwrap();
        asks.with_state(|s| { s.create_ask(new_ask("first", "first"), Utc::now()).unwrap(); }).unwrap();
        queue.list_admission(TARGET).unwrap();
        let stale = asks.shared().unwrap();
        let ids = |admission: &super::super::admission::AdmissionSnapshot| admission.items.iter()
            .map(|item| item.id.clone()).collect::<Vec<_>>();

        // Prepared while the state is current, committed after a newer one.
        queue.clear_session(TARGET).unwrap(); // make the stale listing a write
        let early = queue.prepare_list_admission(TARGET, &stale).unwrap();
        let second = asks.with_state(|s| s.create_ask(new_ask("second", "second"), Utc::now()).unwrap().0.ask_id).unwrap();
        let synced = queue.read(|store| Ok(store.sessions[TARGET].admission_asks_revision)).unwrap();
        assert_eq!(synced, stale.revision + 1, "the owner sync stamps the revision it commits");
        assert!(queue.commit_list_admission(TARGET, early).unwrap().is_none());
        // Prepared from the old snapshot after the newer admission was written.
        let late = queue.prepare_list_admission(TARGET, &stale).unwrap();
        assert!(queue.commit_list_admission(TARGET, late).unwrap().is_none());
        let committed = queue.list_admission_committed(TARGET).unwrap().3;
        assert!(ids(&committed).contains(&second), "the newer admission survives");

        // The fresh listing commits and keeps both asks in order.
        let fresh = queue.list_admission(TARGET).unwrap().3;
        assert_eq!(ids(&fresh).iter().filter(|id| **id == second).count(), 1);
        assert_eq!(fresh.items.len(), 2);
        let stamped = queue.read(|store| Ok(store.sessions[TARGET].admission_asks_revision)).unwrap();
        assert!(stamped >= synced);
    }

    /// A concurrent queue change to the session between the lock-free
    /// projection and its write refuses the write; the retry sees it.
    #[test]
    fn list_admission_refuses_a_projection_over_a_changed_queue() {
        use crate::asks::store::tests::{new_ask, temp_store, TARGET};
        let (asks, _) = temp_store("list-changed-queue");
        let queue = asks.queue_repository().unwrap();
        asks.with_state(|s| { s.create_ask(new_ask("first", "first"), Utc::now()).unwrap(); }).unwrap();
        queue.clear_session(TARGET).unwrap();
        let snapshot = asks.shared().unwrap();
        let prepared = queue.prepare_list_admission(TARGET, &snapshot).unwrap();
        let owner = match queue.enqueue(TARGET, "thread", "request", &params("owner")).unwrap() {
            QueueEnqueueDecision::Queued(item) => item,
            _ => panic!("queued"),
        };
        assert!(queue.commit_list_admission(TARGET, prepared).unwrap().is_none());
        let (_, items, _, admission) = queue.list_admission(TARGET).unwrap();
        assert_eq!(items.len(), 1);
        assert!(admission.items.iter().any(|item| item.kind == "owner" && item.id == owner.queue_id));
        assert!(admission.items.iter().any(|item| item.kind == "ask"));
    }

    /// An owner sync whose commit failed leaves a stamp ahead of the committed
    /// AskState; the locked fallback lowers it, so listings stay fresh.
    #[test]
    fn list_admission_recovers_from_a_stamp_ahead_of_the_committed_asks() {
        use crate::asks::store::tests::{new_ask, temp_store, TARGET};
        let (asks, _) = temp_store("list-stamp-ahead");
        let queue = asks.queue_repository().unwrap();
        asks.with_state(|s| { s.create_ask(new_ask("first", "first"), Utc::now()).unwrap(); }).unwrap();
        queue.mutate(|store| { store.sessions.get_mut(TARGET).unwrap().admission_asks_revision = 1_000; Ok(()) }).unwrap();
        let admission = queue.list_admission(TARGET).unwrap().3;
        assert!(admission.items.iter().any(|item| item.kind == "ask"));
        let revision = asks.shared().unwrap().revision;
        assert_eq!(queue.read(|store| Ok(store.sessions[TARGET].admission_asks_revision)).unwrap(), revision);
        // Back on the lock-free path: an unchanged listing is a pure read.
        assert!(queue.commit_list_admission(TARGET, queue.prepare_list_admission(TARGET, &asks.shared().unwrap()).unwrap()).unwrap().is_some());
    }
}

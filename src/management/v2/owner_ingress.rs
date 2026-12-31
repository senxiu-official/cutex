//! Owner ingress (`owner-ingress-v1`, rush lock contention, reports/lock-ingress.md).
//!
//! Authenticated owner submits use one durable FIFO before the session lane,
//! online or offline. A receipt confirms persistence only. The dispatcher
//! later rechecks the sender, target binding, disposal and stop state, then
//! invokes the ordinary route with the original request and message ids.
//! Explicit ingress clients get received; older clients retain the held shape.
//!
//! A connection is checked out before any SQLite work. Neither the pool mutex
//! nor an ingress transaction may span access to another store or runtime.

use crate::management::v2::control_timing::http::input::Step as InputStep;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::management::server::ManagementRequestContext;
use super::control_timing::http::{ingress_busy, IngressBusy};

pub const CAPABILITY: &str = "owner-ingress-v1";
pub const ALL_CAPABILITY: &str = "owner-ingress-all-v1";

// A placement hint for the ledger, never a decision to send. Calling the
// normal runtime status loader may wait on a manager or transport lock.
static TURN_HINT: OnceLock<fn(&str) -> Option<bool>> = OnceLock::new();

pub fn install_turn_hint(hint: fn(&str) -> Option<bool>) {
    let _ = TURN_HINT.set(hint);
}

pub(super) fn turn_running_hint(session: &str) -> Option<bool> {
    TURN_HINT.get().and_then(|hint| hint(session))
}

pub fn all_available() -> bool {
    running()
}
pub const FLAG: &str = "ingress";
pub const HELD_BY: &str = "ownerIngress";
pub const DATABASE_FILE: &str = "owner-ingress.sqlite3";
/// Same explicit budget as held owner input: a record that never reaches the
/// ordinary route in this time fails visibly (`admission_timeout`).
pub const DISPATCH_BUDGET: Duration = super::owner_held::HELD_BUDGET;
pub const MAX_PENDING_PER_SESSION: i64 = 256;
const SETTLED_RETENTION_DAYS: i64 = 7;
use super::input_ledger::INTERRUPT_SEND_METHOD as INTERRUPT;
mod scheduler;

pub(super) fn dispatch_counts() -> Value { scheduler::counts() }
const SUBMIT: &str = "cutex/userInput/submit";
/// Record states. `handedOff`: the ordinary route took the input (its own
/// stores and events are authoritative from here).
pub const RECEIVED: &str = "received";
// Match the record only after finding the oldest open sequence.
pub(super) const IS_DISPATCHABLE: &str = "state='received' AND stop_held=0";
pub const DISPATCHING: &str = "dispatching";
pub const HANDED_OFF: &str = "handedOff";
pub const FAILED: &str = "failed";
pub const UNCERTAIN: &str = "uncertain";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// `ingress: true`.
    Received,
    /// Older clients, including a cold capability cache without flags.
    LegacyHeld,
}

/// Choose the wire response only. An owner submit which fails validation or
/// cannot be persisted must never take the synchronous route instead.
pub fn requested_mode(method: &str, params: &Value, owner_caller: bool) -> Option<Mode> {
    if method != SUBMIT || !owner_caller || !crate::management::users::owner_input_is_authenticated()
        || !all_available()
    {
        return None;
    }
    Some(if params[FLAG] == true { Mode::Received } else { Mode::LegacyHeld })
}

/// The submit params without the transport flags the route handles before
/// parsing (`ingress`, `allowHeld`, `startIfOffline`; kept in the store).
pub(super) fn parse_plain(params: &Value) -> Result<super::user_input::UserInputSubmitParams, String> {
    let mut wire = held_params(params);
    // The grant envelope is validated and retained by the media path. It
    // never belongs to the user input parser or the public ledger mirror.
    if let Some(object) = wire.as_object_mut() {
        object.remove("mentionGrants");
        // Checked separately by media::preflight. Nonempty lists are rejected.
        object.remove("fileAttachments");
    }
    super::user_input::parse_ingress_submit_params(&wire)
}

/// The params of the equivalent held owner input: the route's own fields
/// only (`park_held_inputs` / `recover_held_after_stop` parse them).
pub fn held_params(params: &Value) -> Value {
    let mut plain = params.clone();
    if let Some(plain) = plain.as_object_mut() {
        for key in [FLAG, "allowHeld", "startIfOffline"] {
            plain.remove(key);
        }
    }
    plain
}

/// Remove the ingress flag (the ordinary route accepts only its own fields).
pub fn strip_flag(params: &mut Value) {
    if let Some(object) = params.as_object_mut() {
        object.remove(FLAG);
    }
}

/// The params the dispatcher submits: no ingress flag, and `allowHeld` so a
/// busy host degrades into the existing held queue instead of failing.
pub fn route_params(params: &Value) -> Value {
    let mut params = params.clone();
    strip_flag(&mut params);
    if let Some(object) = params.as_object_mut() {
        object.insert("allowHeld".into(), Value::Bool(true));
    }
    params
}

/// SHA-256 (hex) of the compact serde_json serialization of `input`.
pub fn body_sha256(input: &Value) -> String {
    let bytes = serde_json::to_vec(input).unwrap_or_default();
    Sha256::digest(&bytes).iter().map(|byte| format!("{byte:02x}")).collect()
}

#[derive(Clone, Debug, PartialEq)]
pub struct Receipt {
    pub sequence: i64,
    pub received_at: String,
    pub state: String,
    pub duplicate: bool,
}

#[derive(Debug)]
pub enum AcceptError {
    /// Same identity, different input.
    Conflict,
    /// Too many undelivered records for the session.
    Full,
    /// The identity's native outcome is unknown: never received again.
    OutcomeUnknown,
    /// The owner disposed of this identity (`input_disposed`).
    Disposed,
    /// A concurrent resend or an ambiguous previous attempt owns this id.
    Pending,
    Storage(anyhow::Error),
}

/// What the ledger mirror needs to place the record (kept for a re-mirror).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MirrorHint {
    pub turn_running: bool,
    pub offline: bool,
    pub legacy_held: bool,
}

fn path() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join("management-v2").join(DATABASE_FILE))
}

// Pool only idle connections. Never block intake behind a large worker scan,
// filesystem setup, a checkpoint or a different session's ledger projection.
fn store() -> &'static Mutex<Vec<(PathBuf, Connection)>> {
    static STORE: OnceLock<Mutex<Vec<(PathBuf, Connection)>>> = OnceLock::new();
    STORE.get_or_init(Default::default)
}

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS owner_ingress(
    session TEXT NOT NULL, client_user_message_id TEXT NOT NULL, seq INTEGER NOT NULL,
    management_request_id TEXT NOT NULL, thread_id TEXT NOT NULL, strategy TEXT NOT NULL,
    body_sha256 TEXT NOT NULL, params TEXT NOT NULL, received_at TEXT NOT NULL,
    state TEXT NOT NULL, outcome TEXT, updated_at TEXT NOT NULL, client_token_id TEXT,
    turn_running INTEGER NOT NULL DEFAULT 0, offline INTEGER NOT NULL DEFAULT 0, legacy_held INTEGER NOT NULL DEFAULT 0,
    intent_sha256 TEXT, resumed_at TEXT, stop_held INTEGER NOT NULL DEFAULT 0,
    prior_failure TEXT, dispatched_seq INTEGER, PRIMARY KEY(session, client_user_message_id), UNIQUE(seq));
  CREATE INDEX IF NOT EXISTS owner_ingress_message ON owner_ingress(client_user_message_id,session);
  CREATE INDEX IF NOT EXISTS owner_ingress_open ON owner_ingress(state, session, seq);";

fn open_db(path: &std::path::Path) -> anyhow::Result<Connection> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut connection = Connection::open(path)?;
    connection.busy_timeout(Duration::from_millis(100))?;
    connection.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")?;
    if !connection.column_exists(None, "owner_ingress", "stop_held")?
        || !connection.column_exists(None, "owner_ingress", "offline")?
        || !connection.column_exists(None, "owner_ingress", "prior_failure")?
        || !connection.column_exists(None, "owner_ingress", "dispatched_seq")?
    {
        // Serialize the first open/migration with SQLite itself. A second
        // opener checks again after acquiring the transaction.
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut connection, "ingress_immediate")?;
        tx.execute_batch(SCHEMA)?;
        if !tx.column_exists(None, "owner_ingress", "offline")? {
            tx.execute_batch("ALTER TABLE owner_ingress ADD COLUMN offline INTEGER NOT NULL DEFAULT 0")?;
        }
        if !tx.column_exists(None, "owner_ingress", "prior_failure")? {
            tx.execute_batch("ALTER TABLE owner_ingress ADD COLUMN prior_failure TEXT")?;
        }
        if !tx.column_exists(None, "owner_ingress", "dispatched_seq")? {
            // Nullable for old explicit-column writers, including rollback.
            // No backfill or payload reads while holding the migration fence.
            tx.execute_batch("ALTER TABLE owner_ingress ADD COLUMN dispatched_seq INTEGER")?;
        }
        if !tx.column_exists(None, "owner_ingress", "stop_held")? {
            tx.execute_batch("ALTER TABLE owner_ingress ADD COLUMN intent_sha256 TEXT;
                ALTER TABLE owner_ingress ADD COLUMN resumed_at TEXT;
                ALTER TABLE owner_ingress ADD COLUMN stop_held INTEGER NOT NULL DEFAULT 0;")?;
        }
        tx.commit()?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(connection)
}

fn with_db<T>(action: impl FnOnce(&mut Connection) -> anyhow::Result<T>) -> anyhow::Result<T> {
    let path = path()?;
    let pooled = {
        let _detail = InputStep::IngressDbWait.enter();
        let wait = crate::platform::lock_accounting::runtime::Wait::start();
        let guard = store().lock().unwrap_or_else(|e| e.into_inner());
        let mut pool = wait.guard(guard, "owner_ingress");
        pool.iter().rposition(|(file, _)| file == &path).map(|i| pool.swap_remove(i).1)
    };
    let _detail = InputStep::IngressDb.enter();
    let mut db = match pooled {
        Some(db) => db,
        None => open_db(&path)?,
    };
    let result = action(&mut db);
    if db.is_autocommit() {
        let _detail = InputStep::IngressDbWait.enter();
        let wait = crate::platform::lock_accounting::runtime::Wait::start();
        let guard = store().lock().unwrap_or_else(|e| e.into_inner());
        let mut pool = wait.guard(guard, "owner_ingress");
        if pool.len() < 16 {
            pool.push((path, db));
        }
    }
    result
}

/// No ingress ever happened on this host: readers need not create the file.
fn store_exists() -> anyhow::Result<bool> {
    Ok(path()?.try_exists()?)
}

fn now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// Independent of both leaf stores. A synchronous user retry only excludes
/// intake of this identity, never the lane or the projection worker. Only
/// retain keys for active operations (and until the next registry access).
#[derive(Default)]
pub(super) struct IdentityFence {
    state: Mutex<IdentityState>,
    changed: Condvar,
}

#[derive(Default)]
struct IdentityState {
    intakes: usize,
    retrying: bool,
    projecting: bool,
    ingress_waiting: bool,
    routing: Option<i64>,
    mirror_deferred: bool,
}

/// These reservations describe the work in progress for ONE message.
/// A state mutex is never held across reads, ledger publication or a send.
pub(super) struct IdentityReservation<'a> {
    fence: &'a IdentityFence,
    intake: bool,
    retry: bool,
    projection: bool,
    route: Option<ReceiptKey<'a>>,
}

impl Drop for IdentityReservation<'_> {
    fn drop(&mut self) {
        let wait = crate::platform::lock_accounting::runtime::Wait::start();
        let guard = self.fence.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut state = wait.guard(guard, "ingress_identity");
        if self.intake { state.intakes -= 1; }
        if self.retry { state.retrying = false; }
        if let Some(key) = self.route {
            if self.projection {
                debug_assert!(state.projecting && state.routing.is_none());
                state.projecting = false;
                state.routing = Some(key.sequence);
                drop(state);
                self.fence.changed.notify_all();
                return;
            }
            state.routing = None;
            let deferred = std::mem::take(&mut state.mirror_deferred);
            let notify = std::mem::take(&mut state.ingress_waiting);
            drop(state);
            if notify { wake(); }
            // A Stop may have retained this very receipt. Replay a skipped
            // job against its exact sequence, never a replacement identity.
            if deferred { schedule_mirror(key.session, key.id, key.sequence); }
        } else if self.projection {
            state.projecting = false;
            let notify = std::mem::take(&mut state.ingress_waiting);
            drop(state);
            self.fence.changed.notify_all();
            if notify { wake(); }
        }
    }
}

pub(super) fn identity_fence(session: &str, id: &str) -> Arc<IdentityFence> {
    type Registry = HashMap<(String, String), Weak<IdentityFence>>;
    static FENCES: OnceLock<Mutex<Registry>> = OnceLock::new();
    let mut registry = FENCES.get_or_init(Default::default).lock().unwrap_or_else(|e| e.into_inner());
    registry.retain(|_, fence| fence.strong_count() > 0);
    let entry = registry.entry((session.into(), id.into())).or_default();
    if let Some(fence) = entry.upgrade() { return fence; }
    let fence = Arc::new(IdentityFence::default());
    *entry = Arc::downgrade(&fence);
    fence
}

// The initial mirror is complete. Reserve the right to settle this
// sequence, without holding the mutex or making point reads and the shared
// mirror worker wait for native delivery. Only the session lane holder
// performs the synchronous terminal projections during this interval.
impl<'a> IdentityReservation<'a> {
    fn route(mut self, key: ReceiptKey<'a>) -> Self {
        debug_assert!(self.projection);
        // Drop transfers the existing reservation under its normal lock.
        // There is no interval in which a repair could take it back.
        self.route = Some(key);
        Self { fence: self.fence, intake: false, retry: false, projection: false, route: Some(key) }
    }
}

enum ProjectionMode { Wait, TryIngress, Mirror { expected: Option<i64> } }

impl IdentityFence {
    pub(super) fn begin_retry(&self, session: &str, id: &str)
        -> anyhow::Result<Option<IdentityReservation<'_>>>
    {
        {
            let wait = crate::platform::lock_accounting::runtime::Wait::start();
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut state = wait.guard(guard, "ingress_identity");
            if state.retrying || state.intakes != 0 || state.projecting || state.routing.is_some() { return Ok(None) }
            state.retrying = true;
        }
        let retry = IdentityReservation { fence: self, intake: false, retry: true, projection: false, route: None };
        Ok((!pending_identity(session, id)?).then_some(retry))
    }

    fn begin_intake(&self, replacing: bool) -> Option<IdentityReservation<'_>> {
        let wait = crate::platform::lock_accounting::runtime::Wait::start();
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut state = wait.guard(guard, "ingress_identity");
        if state.retrying || replacing && (state.projecting || state.routing.is_some()) { return None }
        state.intakes += 1;
        state.projecting |= replacing;
        Some(IdentityReservation { fence: self, intake: true, retry: false, projection: replacing, route: None })
    }

    // A receipt can yield before a claim, expiry or recovery. A point
    // reader joins an unfinished initial projection, then refreshes the
    // ledger. It cannot start a competing projection during settlement.
    fn project(&self, mode: ProjectionMode) -> Option<IdentityReservation<'_>> {
        let wait = crate::platform::lock_accounting::runtime::Wait::start();
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let guard = match mode {
            ProjectionMode::Wait | ProjectionMode::Mirror { .. } => self.changed.wait_while(state, |s| s.projecting)
                .unwrap_or_else(|e| e.into_inner()),
            ProjectionMode::TryIngress => state,
        };
        let mut state = wait.guard(guard, "ingress_identity");
        if let (ProjectionMode::Mirror { expected }, Some(sequence)) = (&mode, state.routing) {
            // A point read always refreshes. A queued job can belong to
            // the Stop that just parked a live receipt, so retain its hint.
            if *expected == Some(sequence) { state.mirror_deferred = true; }
            return None;
        }
        if state.projecting || matches!(mode, ProjectionMode::TryIngress) && state.routing.is_some() {
            state.ingress_waiting = true;
            return None;
        }
        state.projecting = true;
        Some(IdentityReservation { fence: self, intake: false, retry: false, projection: true, route: None })
    }

    fn wait_for_projection(&self) -> IdentityReservation<'_> {
        self.project(ProjectionMode::Wait).expect("waited for projection")
    }
}

/// Persist one owner input (idempotent by session + clientUserMessageId).
/// One IMMEDIATE transaction on this module's file, no nested store locks.
///
/// An existing identity with the same input: `received` / `dispatching` /
/// `handedOff` answer the earlier receipt (the ordinary route and its ledger
/// record carry the outcome); `failed` (nothing was sent) is received again
/// with a new sequence; `uncertain` is refused as outcome unknown.
pub fn accept(
    session: &str,
    thread_id: &str,
    management_request_id: &str,
    params: &Value,
    hint: MirrorHint,
) -> Result<Receipt, AcceptError> {
    accept_prepared(session, thread_id, management_request_id, params, params, hint)
}

// The payload may contain pinned paths. Compare the sender's intent instead,
// ignoring only receipt presentation flags. Keep body_sha256 for older readers.
fn intent_sha256(params: &Value) -> String {
    let mut intent = params.clone();
    if let Some(fields) = intent.as_object_mut() {
        fields.remove(FLAG);
        fields.remove("allowHeld");
        if fields.get("expectedTurnId").is_some_and(Value::is_null) { fields.remove("expectedTurnId"); }
    }
    body_sha256(&intent)
}

/// Reuse the first immutable attachment reference even when the original
/// temporary file no longer exists. The write transaction rechecks intent.
pub(super) fn existing_payload(session: &str, id: &str, original: &Value) -> Result<Option<Value>, AcceptError> {
    let row = with_db(|db| Ok(db.query_row(
        "SELECT intent_sha256, params FROM owner_ingress WHERE session=?1 AND client_user_message_id=?2",
        params![session, id], |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, String>(1)?)),
    ).optional()?)).map_err(|_| AcceptError::Pending)?;
    let Some((intent, text)) = row else { return Ok(None) };
    let prior = serde_json::from_str(&text).map_err(|_| AcceptError::Pending)?;
    if intent.unwrap_or_else(|| intent_sha256(&prior)) != intent_sha256(original) {
        return Err(AcceptError::Conflict);
    }
    Ok(Some(prior))
}

pub(super) fn accept_prepared(
    session: &str, thread_id: &str, management_request_id: &str,
    original: &Value, params: &Value, hint: MirrorHint,
) -> Result<Receipt, AcceptError> {
    let id = params["clientUserMessageId"].as_str().filter(|id| !id.is_empty() && !id.contains('\0'))
        .ok_or(AcceptError::Conflict)?;
    persist(session, thread_id, management_request_id, id, original, params, hint)
}

// Standalone interruptSend selects existing inputs. Never alias a selected
// ledger identity or inject a made-up clientUserMessageId into its payload.
fn interrupt_key(request: &str) -> String {
    format!("\0interruptSend:{request}")
}

fn find_interrupt(session: &str, request: &str) -> anyhow::Result<Option<Value>> {
    if !store_exists()? { return Ok(None) }
    // Reject even a pre-upgrade submit whose user-chosen ID happens to
    // include the reserved prefix. Do not expose dispatch diagnostics.
    with_db(|db| Ok(db.query_row(
        "SELECT seq, state, outcome FROM owner_ingress WHERE session=?1 AND client_user_message_id=?2 AND management_request_id=?3
           AND json_type(params, '$.clientUserMessageId') IS NULL",
        params![session, interrupt_key(request), request], |row| {
            let state: String = row.get(1)?;
            let outcome = row.get::<_, Option<String>>(2)?
                .and_then(|text| serde_json::from_str::<Value>(&text).ok()).unwrap_or(Value::Null);
            let public = match state.as_str() {
                HANDED_OFF => outcome,
                FAILED | UNCERTAIN => json!({
                    "code":outcome["code"].as_str().unwrap_or("request_outcome_unknown"),
                    "message":outcome["message"].as_str().unwrap_or("interrupt outcome unknown; not retried"),
                    "outcomeUnknown":state == UNCERTAIN,
                }),
                _ => Value::Null,
            };
            Ok(json!({"requestId":request, "sequence":row.get::<_,i64>(0)?, "state":state, "outcome":public}))
        },
    ).optional()?))
}

pub(super) fn interrupt_status(session: &str, request: &str) -> Result<Value, super::user_input::UserInputExecutionError> {
    find_interrupt(session, request).map_err(super::server::persistence_user_input_error)?
        .ok_or_else(|| super::input_ledger::route_error("input_not_found", "interrupt receipt not found".into(), false))
}

pub(super) fn accept_interrupt(session: &str, thread: &str, request: &str, params: &Value) -> Result<Receipt, AcceptError> {
    persist(session, thread, request, &interrupt_key(request), params, params, Default::default())
}

fn persist(
    session: &str, thread_id: &str, management_request_id: &str, id: &str,
    original: &Value, params: &Value, hint: MirrorHint,
) -> Result<Receipt, AcceptError> {
    let standalone = id.starts_with('\0');
    let strategy = params["strategy"].as_str().unwrap_or("auto");
    let sha = body_sha256(&original["input"]);
    let intent = intent_sha256(original);
    let stored = serde_json::to_string(params).map_err(|error| AcceptError::Storage(error.into()))?;
    // The device that sent it: dispatch re-checks that it still acts as the owner.
    let token = crate::management::listeners::current_client_token().map(|token| token.token_id);
    // A handed-off identity answers its earlier receipt only while the
    // ordinary route still owns it; one whose held/queued turn ended without
    // a native operation (held expiry, removal) is received again. Read
    // outside the transaction (other stores; never the disposition sidecar).
    // The sequence pins the snapshot: a concurrent re-receive (new
    // sequence) that was handed off again in between is not lost.
    let observed = find_row(session, id).map_err(|_| AcceptError::Pending)?;
    let failed_at = observed.as_ref().filter(|(state, _)| state == FAILED).map(|(_, seq)| *seq);
    let (lost_at, unresolved_at) = match observed {
        Some((state, sequence)) if !standalone && state == HANDED_OFF => match route_ownership(session, id)
            .map_err(AcceptError::Storage)?
        {
            Ownership::Owned => (None, None),
            Ownership::Lost => (Some(sequence), None),
            Ownership::Unresolved => (None, Some(sequence)),
        },
        _ => (None, None),
    };
    #[cfg(test)]
    if let Some(hook) = AFTER_OWNERSHIP_SNAPSHOT.with(|hook| hook.borrow_mut().take()) {
        hook();
    }
    let fence = identity_fence(session, id);
    // A disposal is permanent as soon as the ingress transaction commits.
    // Its ledger projection may still own the fence. On contention only,
    // report that terminal decision without waiting for either fence or
    // authorizing a replacement. Keep a different body a conflict.
    let busy = || {
        let row = with_db(|db| Ok(db.query_row(
            "SELECT body_sha256, outcome FROM owner_ingress WHERE session=?1 AND client_user_message_id=?2 AND state=?3",
            params![session, id, FAILED], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        ).optional()?));
        match row {
            Ok(Some((existing, Some(outcome)))) if disposed_outcome(&outcome) => {
                if existing == sha { AcceptError::Disposed } else { AcceptError::Conflict }
            }
            _ => AcceptError::Pending,
        }
    };
    let replacing = failed_at.or(lost_at);
    let _intake = fence.begin_intake(replacing.is_some()).ok_or_else(busy)?;
    // Do not infer a resend from an open row. Capture a committed failure
    // BEFORE replacing the old sequence, outside both store locks. Preserve
    // the original conflict/disposal checks even if the snapshot failed.
    let prior = if !standalone && replacing.is_some() && super::input_ledger::enabled() {
        super::input_ledger::prior_owner_failure(session, id)
    } else { Ok(None) };
    let outcome = with_db(|db| {
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(db, "ingress_immediate")?;
        let existing: Option<(i64, String, String, String, Option<String>)> = tx.query_row(
            "SELECT seq, body_sha256, received_at, state, outcome, intent_sha256,
                    CASE WHEN intent_sha256 IS NULL THEN params END
             FROM owner_ingress WHERE session=? AND client_user_message_id=?",
            params![session, id], |row| {
                let prior: Option<String> = row.get(5)?;
                let prior = prior.or_else(|| {
                    // r354 stored the original wire params but only hashed input.
                    let raw: String = row.get(6).ok()?;
                    serde_json::from_str(&raw).ok().map(|value| intent_sha256(&value))
                });
                Ok((row.get(0)?, prior.unwrap_or_default(), row.get(2)?, row.get(3)?, row.get(4)?))
            }).optional()?;
        let again = match existing {
            Some((_, existing_intent, ..)) if existing_intent != intent => return Ok(Err(AcceptError::Conflict)),
            // A request ID identifies a single interrupt attempt forever.
            Some((sequence, _, received_at, state, _)) if standalone => {
                return Ok(Ok(Receipt { sequence, received_at, state, duplicate: true }));
            }
            Some((_, _, _, state, _)) if state == UNCERTAIN => return Ok(Err(AcceptError::OutcomeUnknown)),
            // Our own record of the disposal (no sidecar lock on intake).
            Some((_, _, _, state, Some(outcome))) if state == FAILED
                && disposed_outcome(&outcome) => {
                return Ok(Err(AcceptError::Disposed));
            }
            Some((sequence, _, _, state, _)) if state == FAILED => {
                if failed_at != Some(sequence) { return Ok(Err(AcceptError::Pending)); }
                true
            }
            Some((sequence, _, _, state, _)) if state == HANDED_OFF && lost_at == Some(sequence) => true,
            // review-6 B4: nobody holds it any more and its native send is
            // unresolved: no receipt (nothing would deliver it), no resend.
            Some((sequence, _, _, state, _)) if state == HANDED_OFF && unresolved_at == Some(sequence) => {
                return Ok(Err(AcceptError::OutcomeUnknown));
            }
            Some((sequence, _, received_at, state, _)) => {
                return Ok(Ok(Receipt { sequence, received_at, state, duplicate: true }));
            }
            None => false,
        };
        let open: i64 = tx.query_row(
            "SELECT COUNT(*) FROM owner_ingress WHERE session=? AND stop_held=0 AND state IN ('received','dispatching')",
            params![session], |row| row.get(0))?;
        if open >= MAX_PENDING_PER_SESSION {
            return Ok(Err(AcceptError::Full));
        }
        let sequence: i64 = tx.query_row("SELECT COALESCE(MAX(seq), 0) + 1 FROM owner_ingress", [], |row| row.get(0))?;
        anyhow::ensure!((1..=9_007_199_254_740_991).contains(&sequence), "owner receipt sequence exhausted");
        let received_at = now();
        if again {
            let Ok(prior) = prior else { return Ok(Err(AcceptError::Pending)) };
            let proof = prior.map(|pair| serde_json::to_string(&pair)).transpose()?;
            tx.execute(
                "UPDATE owner_ingress SET seq=?3, management_request_id=?4, thread_id=?5, strategy=?6, params=?7,
                    received_at=?8, state='received', outcome=NULL, prior_failure=?12, updated_at=?8, client_token_id=?9,
                    turn_running=?10, legacy_held=?11, intent_sha256=?13, offline=?14,
                    stop_held=0, resumed_at=NULL, dispatched_seq=0
                 WHERE session=?1 AND client_user_message_id=?2",
                params![session, id, sequence, management_request_id, thread_id, strategy, stored, received_at, token,
                    hint.turn_running, hint.legacy_held, proof, intent, hint.offline])?;
        } else {
            tx.execute(
                "INSERT INTO owner_ingress(session, client_user_message_id, seq, management_request_id, thread_id,
                    strategy, body_sha256, params, received_at, state, outcome, updated_at, client_token_id,
                    turn_running, legacy_held, intent_sha256, offline, dispatched_seq)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'received', NULL, ?9, ?10, ?11, ?12, ?13, ?14, 0)",
                params![session, id, sequence, management_request_id, thread_id, strategy, sha, stored, received_at, token,
                    hint.turn_running, hint.legacy_held, intent, hint.offline])?;
        }
        // Stop parks only its snapshot. A subsequent authenticated owner
        // command is a fresh instruction, never part of that snapshot.
        tx.commit()?;
        Ok(Ok(Receipt { sequence, received_at, state: RECEIVED.into(), duplicate: false }))
    }).map_err(AcceptError::Storage)??;
    if !outcome.duplicate {
        wake();
    }
    Ok(outcome)
}

#[cfg(test)]
thread_local! {
    /// Runs once between the ownership snapshot and the transaction of the
    /// next `accept` on this thread (deterministic interleaving tests).
    static AFTER_OWNERSHIP_SNAPSHOT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn after_ownership_snapshot_for_test(hook: impl FnOnce() + 'static) {
    AFTER_OWNERSHIP_SNAPSHOT.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

fn disposed_outcome(text: &str) -> bool {
    serde_json::from_str::<Value>(text).is_ok_and(|outcome| outcome["code"] == "input_disposed")
}

fn find_row(session: &str, id: &str) -> anyhow::Result<Option<(String, i64)>> {
    if !store_exists()? {
        return Ok(None);
    }
    with_db(|db| Ok(db.query_row(
        "SELECT state, seq FROM owner_ingress WHERE session=? AND client_user_message_id=?",
        params![session, id], |row| Ok((row.get(0)?, row.get(1)?))).optional()?))
}

fn find_state(session: &str, id: &str) -> anyhow::Result<Option<String>> {
    Ok(find_row(session, id)?.map(|(state, _)| state))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ownership {
    /// A held input, a queue item or an accepted native delivery: the
    /// earlier receipt.
    Owned,
    /// No C-010 record, nothing held or queued: received again (N2).
    Lost,
    /// Nothing holds it and C-010 says a native send began (`sending` /
    /// `unknown`): outcome unknown (B4).
    Unresolved,
}

/// Read in hand-over order (held, then queue, then C-010) so a send that
/// completes in between is seen as delivered, not as a stale `sending`.
/// A read failure is an error (a retryable storage answer): no receipt
/// that nothing could back, and nothing received again (review-7 B6).
fn route_ownership(session: &str, id: &str) -> anyhow::Result<Ownership> {
    use super::user_input::InputDelivery;
    if super::owner_held::find(session, id)?.is_some() {
        return Ok(Ownership::Owned);
    }
    // One indexed snapshot. A same-ID replay must never load, deserialize
    // or scan every queued message while the HTTP caller waits.
    let (queued, delivery) = super::user_input::user_input_repository()?.ingress_evidence(session, id)?;
    if queued { return Ok(Ownership::Owned); }
    Ok(match delivery {
        None => Ownership::Lost,
        Some(InputDelivery::Accepted { .. }) => Ownership::Owned,
        Some(InputDelivery::Sending { .. } | InputDelivery::Unknown { .. }) => Ownership::Unresolved,
    })
}

/// The submit result for an accepted record.
pub fn result(mode: Mode, client_user_message_id: &str, receipt: &Receipt) -> Value {
    let mut result = json!({
        "clientUserMessageId": client_user_message_id,
        "appServerAccepted": false,
        "nativeRequestId": null,
        "turnId": null,
        "queue": null,
    });
    match mode {
        Mode::Received => {
            result["disposition"] = json!("received");
            result["durable"] = json!(true);
            result["sequence"] = json!(receipt.sequence);
            result["inputId"] = json!(client_user_message_id);
        }
        Mode::LegacyHeld => {
            let until = DateTime::parse_from_rfc3339(&receipt.received_at)
                .map(|at| at.with_timezone(&Utc))
                .unwrap_or_else(|_| Utc::now())
                + chrono::Duration::from_std(DISPATCH_BUDGET).expect("budget");
            result["disposition"] = json!("held");
            result["heldBy"] = json!(HELD_BY);
            result["heldSince"] = json!(receipt.received_at);
            result["heldUntil"] = json!(until.to_rfc3339_opts(SecondsFormat::Millis, true));
        }
    }
    result
}

/// The stored record of an identity (diagnostics and `cutex/input/get`-style lookups).
pub fn find(session: &str, client_user_message_id: &str) -> anyhow::Result<Option<Value>> {
    with_db(|db| {
        Ok(db.query_row(
            "SELECT seq, state, received_at, updated_at, outcome FROM owner_ingress WHERE session=? AND client_user_message_id=?",
            params![session, client_user_message_id],
            |row| Ok(json!({
                "sequence": row.get::<_, i64>(0)?, "state": row.get::<_, String>(1)?,
                "receivedAt": row.get::<_, String>(2)?, "updatedAt": row.get::<_, String>(3)?,
                "outcome": row.get::<_, Option<String>>(4)?
                    .and_then(|text| serde_json::from_str::<Value>(&text).ok()),
            }))).optional()?)
    })
}

/// A synchronous submit or explicit ledger retry can bypass accept().
/// Do not reconstruct an item which Stop may already have transferred.
pub(super) fn check_stop_retry(session: &str, id: &str) -> Result<(), super::user_input::UserInputExecutionError> {
    let blocked = || -> anyhow::Result<bool> {
        if !store_exists()? { return Ok(false); }
        let Some(row) = find(session, id)? else { return Ok(false) };
        Ok((row["state"] == UNCERTAIN && matches!(row["outcome"]["reason"].as_str(),
            Some("interruptedStopParking" | "queuedBeforeSettlement" | "interruptedTurnOperation")))
            || (row["state"] == DISPATCHING && row["outcome"]["parking"] == "stop"))
    };
    if blocked().map_err(super::server::persistence_user_input_error)? {
        return Err(super::user_input::UserInputExecutionError {
            stage: "route".into(), code: "user_input_outcome_unknown".into(),
            message: "an earlier queue transfer cannot be ruled out; check the original message".into(),
            retryable: false, details: json!({"clientUserMessageId": id}), outcome_unknown: true,
        });
    }
    Ok(())
}

/// The dispatcher owns expiry until this exact receipt leaves ingress.
/// Another pending message in the session must not keep a lost input alive.
pub(super) fn pending_identity(session: &str, id: &str) -> anyhow::Result<bool> {
    Ok(matches!(find_state(session, id)?.as_deref(), Some(RECEIVED | DISPATCHING)))
}

/// Whether `session` has records the dispatcher has not handed off. A later
/// owner input of the session must not overtake them.
pub fn has_open(session: &str) -> anyhow::Result<bool> {
    if !store_exists()? {
        return Ok(false);
    }
    with_db(|db| Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM owner_ingress WHERE session=? AND stop_held=0 AND state IN ('received','dispatching'))",
        params![session], |row| row.get::<_, bool>(0))?))
}

/// [`has_open`] for a Stop: an unreadable ingress store counts as having
/// open records (logged), so the stop still records its time and reaches
/// the native interrupt; dispatch parks older records by that time later.
pub fn has_open_for_stop(session: &str) -> bool {
    has_open(session).unwrap_or_else(|error| {
        eprintln!("owner ingress: {session}: store unreadable at stop (counted as pending): {error:#}");
        true
    })
}

#[derive(Clone, Debug, PartialEq)]
pub struct Pending {
    pub session: String,
    pub client_user_message_id: String,
    pub management_request_id: String,
    pub thread_id: String,
    pub params: Value,
    pub received_at: DateTime<Utc>,
    pub sequence: i64,
    pub state: String,
    pub client_token_id: Option<String>,
    retry_mirror: bool,
}

/// A stranded dispatch blocks its session even when a resume has put an
/// older parked receipt back in front of it. Otherwise use the oldest live row.
pub fn heads() -> anyhow::Result<Vec<Pending>> {
    with_db(|db| {
        let mut statement = db.prepare(
            "SELECT i.session, i.client_user_message_id, i.management_request_id, i.thread_id, i.params,
                    COALESCE(i.resumed_at,i.received_at), i.seq, i.state, i.client_token_id, i.prior_failure IS NOT NULL
             FROM owner_ingress i
             JOIN (SELECT session, COALESCE(MIN(CASE WHEN state='dispatching' THEN seq END), MIN(seq)) AS head
                   FROM owner_ingress
                   WHERE stop_held=0 AND state IN ('received','dispatching') GROUP BY session) h
               ON i.session = h.session AND i.seq = h.head
             WHERE i.stop_held=0 ORDER BY i.seq")?;
        let rows = statement.query_map([], pending_row)?.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    })
}

const PENDING_COLUMNS: &str = "session, client_user_message_id, management_request_id, thread_id, params,
    COALESCE(resumed_at,received_at), seq, state, client_token_id, prior_failure IS NOT NULL";

fn pending_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Pending> {
    pending_raw(row).map(decode_pending)
}

fn decode_pending((mut head, params): (Pending, String)) -> Pending {
    head.params = serde_json::from_str(&params).unwrap_or(Value::Null);
    head
}

fn pending_raw(row: &rusqlite::Row<'_>) -> rusqlite::Result<(Pending, String)> {
    let params: String = row.get(4)?;
    let received: String = row.get(5)?;
    Ok((Pending {
        session: row.get(0)?,
        client_user_message_id: row.get(1)?,
        management_request_id: row.get(2)?,
        thread_id: row.get(3)?,
        params: Value::Null,
        received_at: DateTime::parse_from_rfc3339(&received).map(|at| at.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now()),
        sequence: row.get(6)?,
        state: row.get(7)?,
        client_token_id: row.get(8)?,
        retry_mirror: row.get(9)?,
    }, params))
}

fn select_pending(sql_where: &str, bind: &[&dyn rusqlite::ToSql]) -> anyhow::Result<Vec<Pending>> {
    with_db(|db| {
        let mut statement = db.prepare(&format!(
            "SELECT {PENDING_COLUMNS} FROM owner_ingress WHERE {sql_where} ORDER BY seq LIMIT {}",
            MAX_PENDING_PER_SESSION * 4))?;
        let rows = statement.query_map(bind, pending_row)?.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    })
}

/// A resume can make more than one scan page eligible at once. Bound the
/// Stop by its original sequence watermark, not by a page size. Fetch each
/// page after the previous one was parked and release the DB before yielding.
pub(super) struct StopReceipts<'a> {
    session: &'a str,
    after: i64,
    through: i64,
}

pub(super) fn stop_receipts(session: &str) -> anyhow::Result<StopReceipts<'_>> {
    let through = if store_exists()? {
        with_db(|db| Ok(db.query_row(
            &format!("SELECT COALESCE(MAX(seq),0) FROM owner_ingress WHERE session=?1 AND {IS_DISPATCHABLE}"),
            [session], |row| row.get(0),
        )?))?
    } else { 0 };
    Ok(StopReceipts { session, after: 0, through })
}

impl StopReceipts<'_> {
    pub(super) fn next_page(&mut self) -> anyhow::Result<Vec<Pending>> {
        if self.after >= self.through { return Ok(Vec::new()) }
        let page = select_pending(
            &format!("session=?1 AND {IS_DISPATCHABLE} AND seq>?2 AND seq<=?3"),
            &[&self.session, &self.after, &self.through],
        )?;
        self.after = page.last().map_or(self.through, |item| item.sequence);
        Ok(page)
    }
}

fn requires_ingress(record: &Pending) -> bool {
    record.client_token_id.is_some() || record.params.get("mentionGrants").is_some()
        || record.params["input"].as_array().is_none_or(|items| items.iter().any(|v| v["type"] != "text"))
}

/// Keep the first media/device receipt and its eligible suffix in one
/// autocommit UPDATE. The session reservation excludes resume. Re-check the
/// exact sequence and state so a concurrent disposal or reaccept wins.
/// Turn-bound commands must still settle individually with a failure event.
pub(super) fn retain_stop_page(page: &mut Vec<Pending>) -> anyhow::Result<()> {
    let Some(first) = page.first() else { return Ok(()) };
    let session = &first.session;
    let oldest_held: Option<i64> = with_db(|db| Ok(db.query_row(
        "SELECT MIN(seq) FROM owner_ingress WHERE session=?1 AND state='received' AND stop_held=1",
        [session], |row| row.get(0),
    )?))?;
    let boundary = page.iter().find(|item| !item.turn_bound() && requires_ingress(item))
        .map(|item| item.sequence).into_iter().chain(oldest_held).min();
    let Some(boundary) = boundary else { return Ok(()) };
    let keep = |item: &Pending| item.sequence >= boundary && !item.turn_bound();
    let sequences = page.iter().filter(|item| keep(item)).map(|item| item.sequence).collect::<Vec<_>>();
    if sequences.is_empty() { return Ok(()) }
    let encoded = serde_json::to_string(&sequences)?;
    #[cfg(test)]
    let began = Instant::now();
    let held = with_db(|db| {
        let mut statement = db.prepare(
            "UPDATE owner_ingress SET stop_held=1,updated_at=?3
             WHERE session=?1 AND state='received' AND stop_held=0 AND seq IN (SELECT value FROM json_each(?2))
             RETURNING seq")?;
        let held = statement.query_map(params![session, encoded, now()], |row| row.get::<_, i64>(0))?
            .collect::<rusqlite::Result<std::collections::HashSet<_>>>()?;
        Ok(held)
    })?;
    #[cfg(test)]
    STOP_PAGE_WRITES.with(|writes| writes.borrow_mut().push((held.len(), began.elapsed())));
    if super::input_ledger::enabled() {
        for item in page.iter().filter(|item| held.contains(&item.sequence)) {
            schedule_mirror(session, &item.client_user_message_id, item.sequence);
        }
    }
    page.retain(|item| !keep(item));
    Ok(())
}

#[cfg(test)]
thread_local! {
    static STOP_PAGE_WRITES: std::cell::RefCell<Vec<(usize, Duration)>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Full snapshot for diagnostics. Stop consumes pages instead of materializing
/// the combined payloads of all resumed groups.
pub fn open_received(session: &str) -> anyhow::Result<Vec<Pending>> {
    let mut snapshot = stop_receipts(session)?;
    let mut all = Vec::new();
    loop {
        let page = snapshot.next_page()?;
        if page.is_empty() { break }
        all.extend(page);
    }
    Ok(all)
}

/// `received` records older than the dispatch budget (any session).
fn overdue() -> anyhow::Result<Vec<Pending>> {
    let cutoff = (Utc::now() - chrono::Duration::from_std(DISPATCH_BUDGET).expect("budget"))
        .to_rfc3339_opts(SecondsFormat::Millis, true);
    select_pending(&format!("{IS_DISPATCHABLE} AND COALESCE(resumed_at,received_at) < ?1"), &[&cutoff])
}

fn dispatching() -> anyhow::Result<Vec<Pending>> {
    select_pending("state='dispatching'", &[])
}

/// The equivalent held owner input: the shapes `queue_pause` parks after a
/// Stop and compares with the stop time.
pub fn as_held(record: &Pending) -> super::owner_held::HeldOwnerInput {
    let mut held = super::owner_held::HeldOwnerInput::new(
        &record.session, &record.client_user_message_id, &record.management_request_id, &record.thread_id,
        held_params(&record.params), false, record.received_at,
    );
    held.owner_authorized = Some(true);
    held
}

fn turn_bound(params: &Value) -> bool {
    params["strategy"] == "interrupt" || params["expectedTurnId"].is_string()
        || params.get("joinDelegation").is_some() || params.get("interruptSend").is_some()
}

/// The ordinary paused queue cannot carry a grant envelope, original device,
/// or a frozen interrupt selection. Park the affected suffix of this Stop
/// snapshot separately from later arrivals. Only explicit owner resume
/// puts it back in the active FIFO at its original sequence.
pub(super) fn hold_at_stop(record: &Pending, claimed: bool) -> anyhow::Result<bool> {
    let from = if claimed { DISPATCHING } else { RECEIVED };
    if record.turn_bound() {
        finish_failed(record, &[from], "turn_conflict",
            "the original turn was stopped before dispatch; nothing was sent", false)?;
        return Ok(true);
    }
    retain_receipt(record, from, requires_ingress(record))
}

fn retain_receipt(record: &Pending, from: &str, keep: bool) -> anyhow::Result<bool> {
    let retained = with_db(|db| Ok(db.execute(
        "UPDATE owner_ingress SET state='received',stop_held=1,updated_at=?4
         WHERE session=?1 AND seq=?2 AND state=?3 AND (?5 OR EXISTS (
             SELECT 1 FROM owner_ingress WHERE session=?1 AND state='received' AND stop_held=1 AND seq<?2))",
        params![record.session, record.sequence, from, now(), keep])? != 0))?;
    if retained && super::input_ledger::enabled() {
        schedule_mirror(&record.session, &record.client_user_message_id, record.sequence);
    }
    Ok(retained)
}

pub(super) fn resume_stopped(session: &str) -> anyhow::Result<bool> {
    if !store_exists()? { return Ok(false) }
    let changed = with_db(|db| Ok(db.execute(
        "UPDATE owner_ingress SET stop_held=0, resumed_at=?2, updated_at=?2
         WHERE session=?1 AND state='received' AND stop_held=1", params![session, now()])?))?;
    if changed != 0 { wake(); }
    Ok(changed != 0)
}

/// Persist intent before crossing into the queue database. Even if the
/// item is later merged or removed, recovery must never send it again.
pub(super) fn begin_parking(record: &Pending, claimed: bool) -> anyhow::Result<bool> {
    record.key().transition(&[if claimed { DISPATCHING } else { RECEIVED }], DISPATCHING, Some(&json!({"parking": "stop"})))
}

/// A Stop moved this record into the paused queue (under the session lane).
pub fn mark_parked(record: &Pending) -> anyhow::Result<bool> {
    record.key().transition(&[RECEIVED, DISPATCHING], HANDED_OFF,
        Some(&json!({"disposition": "queued", "parked": "stop"})))
}

/// A failed or lost input may be received again with the same identity
/// but a new sequence, sender, route and position in the session FIFO.
#[derive(Clone, Copy)]
struct ReceiptKey<'a> {
    session: &'a str,
    id: &'a str,
    sequence: i64,
}

impl Pending {
    pub(super) fn method(&self) -> &'static str {
        if self.client_user_message_id.starts_with('\0') && self.params.get("clientUserMessageId").is_none() {
            INTERRUPT
        } else {
            SUBMIT
        }
    }

    fn interrupt_selection(&self) -> bool {
        self.method() == INTERRUPT || self.params.get("interruptSend").is_some()
    }

    fn turn_bound(&self) -> bool {
        self.method() == INTERRUPT || turn_bound(&self.params)
    }

    fn key(&self) -> ReceiptKey<'_> {
        ReceiptKey { session: &self.session, id: &self.client_user_message_id, sequence: self.sequence }
    }
}

impl ReceiptKey<'_> {
    /// False if this receipt was replaced or its state is no longer in `from`.
    fn transition(self, from: &[&str], to: &str, outcome: Option<&Value>) -> anyhow::Result<bool> {
        // Once a snapshot has been read, either its mirror finishes before
        // terminal settlement, or it observes the closed row and does nothing.
        let fence = matches!(to, FAILED | UNCERTAIN | HANDED_OFF).then(|| identity_fence(self.session, self.id));
        let _projection = fence.as_ref().map(|f| {
            let _detail = InputStep::MirrorWait.enter();
            f.wait_for_projection()
        });
        Ok(commit_transition(self, from, to, outcome)?.is_some())
    }
}

struct Committed {
    after_host_busy: bool,
}

fn commit_transition(key: ReceiptKey<'_>, from: &[&str], to: &str,
    outcome: Option<&Value>) -> anyhow::Result<Option<Committed>>
{
    // A retry can run out of time in the sweep or before another dispatch.
    // Read its last cause in the same CAS transaction, never in a second lookup.
    let timeout = to == FAILED && outcome.and_then(|v| v["code"].as_str()) == Some(super::owner_held::ADMISSION_TIMEOUT_CODE);
    let outcome = outcome.map(serde_json::to_string).transpose()?;
    let committed = with_db(|db| {
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(db, "ingress_immediate")?;
        let current = tx.query_row(
            // Diagnostics only. A new sequence starts a fresh queue age.
            // Legacy writers leave NULL or a previous sequence, so use
            // the pre-existing outcome and update time as best effort.
            "SELECT state, outcome, CASE WHEN dispatched_seq=seq THEN 1
                    WHEN dispatched_seq=0 THEN 0
                    ELSE outcome IS NOT NULL OR updated_at<>COALESCE(resumed_at,received_at) END
             FROM owner_ingress WHERE session=? AND client_user_message_id=? AND seq=? AND stop_held=0",
            params![key.session, key.id, key.sequence], |row| {
                let after_host_busy = timeout && row.get_ref(1)?.as_str().ok()
                    .and_then(|text| serde_json::from_str::<Value>(text).ok())
                    .is_some_and(|v| v["lastHostBusy"] == true);
                Ok((row.get::<_, String>(0)?, after_host_busy, row.get::<_, bool>(2)?))
            }).optional()?;
        let Some((_, after_host_busy, retried)) = current.filter(|(state, _, _)| from.contains(&state.as_str())) else {
            return Ok(None);
        };
        let changed = tx.execute(
            "UPDATE owner_ingress SET state=?3, outcome=COALESCE(?4, outcome), updated_at=?5,
                dispatched_seq=CASE WHEN ?3='dispatching' THEN seq ELSE dispatched_seq END
             WHERE session=?1 AND client_user_message_id=?2 AND seq=?6",
            params![key.session, key.id, to, outcome, now(), key.sequence])?;
        if changed != 1 {
            return Ok(None);
        }
        tx.commit()?;
        use super::control_timing::http::input::{committed, ReceiptState};
        match to {
            RECEIVED => committed(ReceiptState::Received),
            DISPATCHING => super::control_timing::http::input::dispatched(retried),
            HANDED_OFF => committed(ReceiptState::HandedOff),
            FAILED => committed(ReceiptState::Failed),
            UNCERTAIN => committed(ReceiptState::Uncertain),
            _ => {}
        }
        Ok(Some(Committed { after_host_busy }))
    })?;
    // A receipt's original wake may have been consumed while HTTP had
    // claimed the session. Background workers already rescan on success.
    if committed.is_some() && from.contains(&DISPATCHING) && to != DISPATCHING
        && (to == RECEIVED || DISPATCH.with(|d| d.borrow().as_ref().is_none_or(|k| !k.background)))
    {
        wake();
    }
    Ok(committed)
}

/// Startup: a record a previous process was dispatching is re-run. The
/// ordinary route is safe to repeat for an identity (a client retry): its
/// identity registration and the C-010 delivery record decide whether
/// anything was already sent, and an unknown native outcome is not resent.
/// Settled records older than the retention are removed.
pub fn recover() -> anyhow::Result<()> {
    let cutoff = (Utc::now() - chrono::Duration::days(SETTLED_RETENTION_DAYS))
        .to_rfc3339_opts(SecondsFormat::Millis, true);
    let interrupted: Vec<(String, String, i64)> = with_db(|db| {
        db.execute("DELETE FROM owner_ingress WHERE state NOT IN ('received','dispatching') AND updated_at < ?1",
            params![cutoff])?;
        let mut statement = db.prepare("SELECT session, client_user_message_id, seq FROM owner_ingress WHERE state='dispatching'")?;
        let rows = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    })?;
    for (session, id, sequence) in interrupted {
        // One unreadable record must not stop the others (it stays
        // dispatching; the running sweep retries it).
        if let Err(error) = try_settle_stranded(ReceiptKey { session: &session, id: &id, sequence }) {
            let _ = error;
            super::owner_held::note_unreadable(&session, "ingress recovery");
        }
    }
    Ok(())
}

/// A drain may recover and reclaim the same sequence between the scan and
/// settlement. Keep the session lane from the evidence read through the CAS,
/// just as the dispatch and synchronous drain do. Never wait behind a sender.
fn try_settle_stranded(key: ReceiptKey<'_>) -> anyhow::Result<()> {
    use super::session_coordination::{session_lane, ReservationError};
    super::contract_validation::prepare_cutex_event_validation();
    let lane = session_lane(key.session)?;
    // Neither request queues. Give the projection back immediately if a
    // Stop or another worker has the lane, before reading any store.
    let fence = identity_fence(key.session, key.id);
    let Some(projection) = IdentityFence::project(&fence, ProjectionMode::TryIngress) else { return Ok(()) };
    let _reservation = match lane.try_lock() {
        Ok(reservation) => reservation,
        Err(ReservationError::WouldBlock) => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if matches!(find_row(key.session, key.id)?, Some((state, seq)) if state == DISPATCHING && seq == key.sequence) {
        let _route = IdentityReservation::route(projection, key);
        settle_interrupted(key)?;
    }
    Ok(())
}

/// A dispatch that did not finish (restart, worker failure). Re-run it only
/// when the C-010 delivery record shows no native operation began: a
/// `sending` / `unknown` record is never resent (the route's own idle-time
/// retry of such a record must not run for it), and any other record means
/// the route took the input.
fn settle_interrupted(key: ReceiptKey<'_>) -> anyhow::Result<()> {
    let Some(row) = find(key.session, key.id)? else { return Ok(()) };
    if row["sequence"] != key.sequence || row["state"] != DISPATCHING {
        return Ok(());
    }
    let pending = select_pending("session=?1 AND seq=?2", &[&key.session, &key.sequence])?;
    let Some(head) = pending.first() else { return Ok(()) };
    // An interrupt can have stopped a turn even before the carrier's C-010
    // send starts. Absence of a delivery row cannot authorize replay.
    if head.turn_bound() && row["outcome"]["parking"] != "stop" {
        if head.method() == SUBMIT { mirror_open(key.session, key.id, MirrorRequest::Settlement { sequence: key.sequence }); }
        if key.transition(&[DISPATCHING], UNCERTAIN, Some(&json!({
            "reason":"interruptedTurnOperation", "outcomeUnknown":true
        })))? {
            if head.method() == INTERRUPT {
                interrupt_failure(head, "request_outcome_unknown", "interrupt outcome unknown; not retried", true);
            } else {
                note_uncertain(key.session, key.id, true);
            }
        }
        return Ok(());
    }
    let cause = if row["outcome"]["parking"] == "stop" {
        EvidenceCause::StopParking
    } else {
        EvidenceCause::Interrupted
    };
    if !settle_evidence(key, &[DISPATCHING], cause)? {
        key.transition(&[DISPATCHING], RECEIVED, None)?;
    }
    Ok(())
}

/// A record became uncertain here (not through the route): the ledger says
/// so at once; with the ledger off, clients learn it from one
/// `cutex/userInput/failed` event with `outcomeUnknown` (as the route
/// publishes for its own unknown outcomes). Never a resend.
fn note_uncertain(session: &str, id: &str, stop: bool) {
    if super::input_ledger::enabled() {
        super::input_ledger_owner::ingress_uncertain(session, id, stop);
        return;
    }
    let record = select_pending("session=?1 AND client_user_message_id=?2", &[&session, &id])
        .ok().and_then(|rows| rows.into_iter().next());
    if let Some(record) = record {
        if let Err(error) = publish_failed(&record, "request_outcome_unknown",
            "this message may have been queued or sent; its outcome is unknown and it is not resent", false, true)
        {
            eprintln!("owner ingress: {session}: outcome-unknown event: {error:#}");
        }
    }
}

/// Stop snapshots received inputs under the session lane. Never fail a
/// snapshot it can still enqueue, or wait behind it on the sweep worker.
fn expire(record: &Pending) -> anyhow::Result<()> {
    use super::session_coordination::{session_lane, ReservationError};
    super::contract_validation::prepare_cutex_event_validation();
    let lane = session_lane(&record.session)?;
    // Neither request queues. Give the projection back immediately if a
    // Stop or another worker has the lane, before reading any store.
    let fence = identity_fence(&record.session, &record.client_user_message_id);
    let Some(projection) = IdentityFence::project(&fence, ProjectionMode::TryIngress) else { return Ok(()) };
    let _reservation = match lane.try_lock() {
        Ok(reservation) => reservation,
        Err(ReservationError::WouldBlock) => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if !still_active(record)? { return Ok(()) }
    let _route = IdentityReservation::route(projection, record.key());
    expire_reserved(record, RECEIVED)
}

// A stop or resume may have won between taking a snapshot and reserving the lane.
fn still_active(record: &Pending) -> anyhow::Result<bool> {
    let current = with_db(|db| Ok(db.query_row(
        "SELECT COALESCE(resumed_at,received_at) FROM owner_ingress WHERE session=? AND seq=? AND state='received' AND stop_held=0",
        params![record.session, record.sequence], |r| r.get::<_,String>(0)).optional()?))?;
    Ok(current.as_deref().and_then(crate::asks::parse_time) == Some(record.received_at))
}

// A resume can restore an earlier sequence after the scheduler reads its
// candidate but before it owns the lane. Never let that stale choice pass.
fn still_head(record: &Pending) -> anyhow::Result<bool> {
    let current = with_db(|db| Ok(db.query_row(
        "SELECT seq, COALESCE(resumed_at,received_at) FROM owner_ingress WHERE session=? AND state IN ('received','dispatching') AND stop_held=0
         ORDER BY (state='dispatching') DESC, seq LIMIT 1",
        params![record.session], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))).optional()?))?;
    Ok(current.is_some_and(|(seq, at)| seq == record.sequence
        && crate::asks::parse_time(&at) == Some(record.received_at)))
}

fn expire_reserved(record: &Pending, state: &str) -> anyhow::Result<()> {
    // Both callers hold the lane. DISPATCHING here is exclusively our new
    // claim, before invocation. Stranded claims go through settle_interrupted.
    // A completed Stop may predate the entire outage. Keep its receipt even
    // after the normal deadline, without transferring a device or grant to
    // a less restrictive queue. Never reopen evidence of a prior execution.
    let queue = super::user_input::user_input_repository()?;
    if super::queue_pause::stop_recovery_plan(&as_held(record), queue)
        .map_err(|error| anyhow::anyhow!("{}: {}", error.code, error.message))?.is_some()
    {
        if record.turn_bound() {
            return finish_failed(record, &[state], "turn_conflict",
                "the original turn was stopped before dispatch; nothing was sent", false);
        }
        if settle_evidence(record.key(), &[state], EvidenceCause::Expired)? {
            return Ok(());
        }
        if super::owner_held::find(&record.session, &record.client_user_message_id)?.is_some() {
            record.key().transition(&[state], HANDED_OFF, Some(&json!({"disposition":"held"})))?;
            return Ok(());
        }
        retain_receipt(record, state, true)?;
        return Ok(());
    }
    finish_failed(record, &[state], super::owner_held::ADMISSION_TIMEOUT_CODE,
        "the message waited too long for admission; it was not sent", true)
}

fn signal() -> &'static (Mutex<u64>, Condvar) {
    static SIGNAL: OnceLock<(Mutex<u64>, Condvar)> = OnceLock::new();
    SIGNAL.get_or_init(|| (Mutex::new(0), Condvar::new()))
}

pub fn wake() {
    let (count, condvar) = signal();
    if let Ok(mut count) = count.lock() {
        *count = count.wrapping_add(1);
    }
    condvar.notify_one();
}

fn wait(seen: u64, timeout: Duration) -> u64 {
    let (count, condvar) = signal();
    let Ok(guard) = count.lock() else { return seen };
    if *guard != seen {
        return *guard;
    }
    condvar.wait_timeout(guard, timeout).map(|(guard, _)| *guard).unwrap_or(seen)
}

thread_local! {
    static DISPATCH: std::cell::RefCell<Option<DispatchKey>> = const { std::cell::RefCell::new(None) };
    static ROUTE: std::cell::Cell<RouteStage> = const { std::cell::Cell::new(RouteStage::Pending) };
}

// Both paths recheck the original device. Only pass() may wait for a writer.
struct DispatchKey {
    session: String, message: String, thread: String, request: String, token: Option<String>,
    background: bool,
    with_grants: bool,
    require_full: bool,
    images: Option<super::owner_ingress_media::Proof>,
}

struct RestoreDispatch(Option<DispatchKey>);
impl Drop for RestoreDispatch {
    fn drop(&mut self) {
        DISPATCH.with(|key| { key.replace(self.0.take()); });
    }
}

fn background(head: &Pending) -> RestoreDispatch {
    dispatch_scope(head, true)
}

fn dispatch_scope(head: &Pending, background: bool) -> RestoreDispatch {
    RestoreDispatch(DISPATCH.with(|key| key.replace(Some(DispatchKey {
        session: head.session.clone(), message: head.client_user_message_id.clone(),
        thread: head.thread_id.clone(), request: head.management_request_id.clone(),
        token: head.client_token_id.clone(), background,
        with_grants: head.params.get("mentionGrants").is_some(),
        require_full: super::owner_ingress_media::requires_full(&head.params),
        images: None,
    }))))
}

// Reuse the bytes and header result of this exact dispatch. In particular,
// an image with unknown dimensions must not trigger another read in the lane.
pub(super) fn inspected_image(path: &str) -> bool {
    DISPATCH.with(|key| key.borrow().as_ref().and_then(|k| k.images.as_ref())
        .is_some_and(|images| images.contains(path)))
}

pub(super) fn inspected_snapshots(
    session: &str, message: &str, input: &[Value],
) -> anyhow::Result<Option<Vec<super::owner_images::Snapshot>>> {
    DISPATCH.with(|key| key.borrow_mut().as_mut()
        .filter(|k| k.session == session && k.message == message)
        .and_then(|k| k.images.as_mut())
        .map(|images| images.snapshots(input)).transpose())
}

/// Only the grant route for this exact authenticated worker may use
/// an ingress projection as the first registration of a grant message.
pub(super) fn grant_dispatch(session: &str, message: &str, request: &str) -> bool {
    DISPATCH.with(|key| key.borrow().as_ref().is_some_and(|k|
        k.with_grants && k.session == session && k.message == message && k.request == request))
}

fn matching_dispatch<T>(
    command: &super::user_input::UserInputSubmitCommand,
    read: impl FnOnce(&DispatchKey) -> T,
) -> Option<T> {
    DISPATCH.with(|key| key.borrow().as_ref().filter(|k|
        k.session == command.cutex_session_id && k.message == command.params.client_user_message_id
        && k.thread == command.thread_id && (k.request == command.management_request_id
            || k.with_grants && super::mention_grants::current_dispatch(
                &k.session, &k.message, &command.management_request_id))
    ).map(read))
}

pub(crate) fn is_background_head(command: &super::user_input::UserInputSubmitCommand) -> bool {
    matching_dispatch(command, |k| k.background) == Some(true)
}

pub fn dispatch_authorized(command: &super::user_input::UserInputSubmitCommand) -> bool {
    check_dispatch_authorized(command).unwrap_or(false)
}

pub fn check_dispatch_authorized(command: &super::user_input::UserInputSubmitCommand)
    -> Result<bool, super::user_input::UserInputExecutionError>
{
    match matching_dispatch(command, |k| (k.token.clone(), k.require_full)) {
        None => Ok(true),
        Some((token, full)) => super::owner_ingress_media::check_token(token.as_deref(), full),
    }
}

#[derive(Clone, Copy, PartialEq)]
enum RouteStage { Pending, Accepted, Invoking }

// routeAccepted precedes registration and the final grant check. If those
// fail we owe the owner a failure event, but must not rerun the whole route.
pub fn note_route_accepted() {
    ROUTE.with(|stage| stage.set(RouteStage::Accepted));
}

pub(super) fn note_invocation() {
    ROUTE.with(|stage| stage.set(RouteStage::Invoking));
}

/// Per-session retry time of a head the route refused before accepting it.
fn retry_after() -> &'static Mutex<HashMap<String, Instant>> {
    static RETRY: OnceLock<Mutex<HashMap<String, Instant>>> = OnceLock::new();
    RETRY.get_or_init(Default::default)
}

static RUNNING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Ingress is offered only while its dispatcher runs in this process.
pub fn running() -> bool {
    RUNNING.load(std::sync::atomic::Ordering::Acquire)
}

#[cfg(test)]
pub(crate) fn set_running_for_test(value: bool) {
    RUNNING.store(value, std::sync::atomic::Ordering::Release);
}

const SWEEP_EVERY: Duration = Duration::from_secs(5);

pub fn spawn(context: ManagementRequestContext) -> anyhow::Result<()> {
    // The listener uses this same OnceLock before readiness. Recovery and
    // workers start first, so complete its one cold compile before either.
    super::contract_validation::prepare_cutex_event_validation();
    // Recovery failures are logged per record and retried by the sweep; the
    // workers always start, so open records are never stranded.
    if let Err(error) = recover() {
        eprintln!("owner ingress: recovery: {error:#}");
    }
    for worker in 0..scheduler::WORKERS {
        std::thread::Builder::new()
            .name(format!("cutex-owner-ingress-{worker}"))
            .spawn(move || scheduler::worker(context, worker))?;
    }
    RUNNING.store(true, std::sync::atomic::Ordering::Release);
    Ok(())
}

/// Periodic upkeep (worker 0): expire overdue records, settle stranded
/// `dispatching` records (C-010 first, never a blind resend), retry recovery.
pub fn sweep() -> anyhow::Result<()> {
    for record in overdue()? {
        if let Err(error) = expire(&record) {
            let _ = error;
            super::owner_held::note_unreadable(&record.session, "ingress expiry");
        }
    }
    for record in dispatching()? {
        if let Err(error) = try_settle_stranded(record.key()) {
            let _ = error;
            super::owner_held::note_unreadable(&record.session, "ingress settle");
        }
    }
    Ok(())
}

/// One pass over the session heads. True when a head was dispatched.
pub fn pass(context: ManagementRequestContext) -> anyhow::Result<bool> {
    Ok(scheduler::scan(context)? == scheduler::Scan::Progress)
}

type Inspection = Result<super::owner_ingress_media::Proof, super::user_input::UserInputExecutionError>;

fn needs_inspection(head: &Pending) -> bool {
    head.method() == SUBMIT && super::owner_ingress_media::needs_read(&head.params)
}

/// Dispatch one session head with its session lane held by this thread
/// (a dispatcher worker, or a synchronous submit draining first).
/// False leaves the head unclaimed. Do not overtake it or spin on it.
fn dispatch_head(
    context: ManagementRequestContext,
    head: &Pending,
    inspection: Option<Inspection>,
    reservation: &super::session_coordination::OperationReservation<'_>,
) -> anyhow::Result<bool> {
    let _timing = super::control_timing::http::worker(&head.management_request_id);
    super::control_timing::http::input::ingress_age(Utc::now() - head.received_at);
    let mut detail = InputStep::WorkerClaim.enter();
    if !still_head(head)? { return Ok(false); }
    // Reserve projection before the receipt CAS. A busy mirror must leave
    // the row received and visible to Stop. No mutex spans the CAS.
    let fence;
    let projection = if head.method() == SUBMIT {
        fence = identity_fence(&head.session, &head.client_user_message_id);
        let _wait = InputStep::MirrorWait.enter();
        let Some(guard) = fence.project(ProjectionMode::TryIngress) else { return Ok(false) };
        Some(guard)
    } else { None };
    if !head.key().transition(&[RECEIVED], DISPATCHING, None)? { return Ok(false); }
    scheduler::claimed();
    detail.next(InputStep::WorkerMirror);
    if projection.is_some() && (head.retry_mirror || super::input_ledger::enabled()) {
        let _apply = InputStep::MirrorApply.enter();
        mirror_locked(&head.session, &head.client_user_message_id, Some(head.sequence));
    }
    let _route = projection.map(|guard| IdentityReservation::route(guard, head.key()));
    // Past the budget before admission: fail visibly as held input does.
    if Utc::now() - head.received_at >= chrono::Duration::from_std(DISPATCH_BUDGET).expect("budget") {
        return expire_reserved(head, DISPATCHING).map(|()| true);
    }
    detail.next(InputStep::WorkerRoute);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| deliver(context, head, inspection, reservation)))
        .unwrap_or_else(|_| Err(anyhow::anyhow!("owner ingress dispatch panicked")));
    if let Err(error) = outcome {
        detail.next(InputStep::WorkerRecover);
        // Failed around the route: re-run only when no native operation
        // began (C-010), else record it uncertain.
        eprintln!("owner ingress: {}: {error:#}", head.session);
        settle_interrupted(head.key())?;
        defer(&head.session);
    }
    Ok(true)
}

/// Longest a synchronous submit spends delivering earlier records.
const DRAIN_BUDGET: Duration = Duration::from_secs(5);

fn stops_waiting() -> &'static Mutex<HashMap<String, u32>> {
    static WAITING: OnceLock<Mutex<HashMap<String, u32>>> = OnceLock::new();
    WAITING.get_or_init(|| Mutex::new(HashMap::new()))
}

/// A Stop of `session` waiting for its session lane (dropped once it has
/// the lane): a draining submit yields before its next record.
pub struct StopWaiting(String);

pub fn stop_waiting(session: &str) -> StopWaiting {
    if let Ok(mut waiting) = stops_waiting().lock() {
        *waiting.entry(session.to_owned()).or_default() += 1;
    }
    StopWaiting(session.to_owned())
}

impl Drop for StopWaiting {
    fn drop(&mut self) {
        if let Ok(mut waiting) = stops_waiting().lock() {
            if let Some(count) = waiting.get_mut(&self.0) {
                *count -= 1;
                if *count == 0 {
                    waiting.remove(&self.0);
                    // A scan may have yielded to Stop before it took a
                    // ticket. If Stop still owns the lane the next scan
                    // will register a release wake there.
                    drop(waiting);
                    wake();
                }
            }
        }
    }
}

fn stop_is_waiting(session: &str) -> bool {
    stops_waiting().lock().is_ok_and(|waiting| waiting.contains_key(session))
}

/// review-2 N1: a synchronous submit (attachments, mentions, interrupt,
/// interruptSend, an old client) holding the session lane first hands this
/// session's undelivered ingress records to the ordinary route, in order, on
/// its own thread: the dispatcher's try-lock always yields the lane to a
/// waiting request, so without this the request would overtake or bounce.
/// True when nothing of the session is open any more; false (the caller
/// answers a retryable error, nothing of its own sent) when the store is
/// unreadable, a record went back to waiting, or the budget ran out.
pub fn drain_session(
    context: ManagementRequestContext,
    session: &str,
    reservation: Option<&super::session_coordination::OperationReservation<'_>>,
) -> bool {
    let _detail = InputStep::DrainEarlier.enter();
    if !running() {
        return true;
    }
    match has_open(session) {
        Ok(false) => return true,
        Ok(true) => {}
        Err(_) => return false,
    }
    let Some(reservation) = reservation else { return false };
    // The caller's device identity is not the sender of these records; the
    // route runs as the dispatcher would (sender re-checked per record).
    struct RestoreToken(Option<crate::management::client_tokens::VerifiedClientToken>);
    impl Drop for RestoreToken {
        fn drop(&mut self) {
            crate::management::listeners::set_current_client_token(self.0.take());
        }
    }
    let _token = RestoreToken(crate::management::listeners::current_client_token());
    crate::management::listeners::set_current_client_token(None);
    let deadline = Instant::now() + DRAIN_BUDGET;
    loop {
        let head = match scheduler::drain_head(session) {
            Ok(head) => head,
            Err(_) => return false,
        };
        let Some(head) = head else { return true };
        // A waiting Stop goes before the rest (it parks them); this request
        // was not accepted and the client retries.
        if Instant::now() >= deadline || stop_is_waiting(session) {
            return false;
        }
        if head.state == DISPATCHING {
            // Nobody else can be delivering it while this thread holds the
            // lane: a stranded claim (C-010 first, never a blind resend).
            let fence = identity_fence(session, &head.client_user_message_id);
            let Some(projection) = IdentityFence::project(&fence, ProjectionMode::TryIngress) else { return false };
            let _route = IdentityReservation::route(projection, head.key());
            if settle_interrupted(head.key()).is_err() {
                return false;
            }
            continue;
        }
        // The caller owns the outer reservation. Never hash media in it
        // or overtake the row being inspected by a background worker.
        if needs_inspection(&head) {
            wake();
            return false;
        }
        let _dispatch = dispatch_scope(&head, false);
        if !matches!(dispatch_head(context, &head, None, reservation), Ok(true)) {
            return false;
        }
        // Went back to waiting (a retryable refusal): later input must not
        // pass it; the caller retries.
        if find_state(session, &head.client_user_message_id).ok().flatten().as_deref() == Some(RECEIVED) {
            return false;
        }
    }
}

fn defer(session: &str) {
    if let Ok(mut retry) = retry_after().lock() {
        retry.insert(session.to_owned(), Instant::now() + Duration::from_millis(250));
    }
}

fn prune_retry(
    retry: &Mutex<HashMap<String, Instant>>,
    session: &str,
    open: impl FnOnce(&str) -> anyhow::Result<bool>,
) {
    // The read may queue for SQLite. Never retain the global backoff mutex
    // through it or erase a newer deferral that raced the read.
    let Some(observed) = retry.lock().ok().and_then(|r| r.get(session).copied()) else { return };
    if matches!(open(session), Ok(false)) {
        if let Ok(mut retry) = retry.lock() {
            if retry.get(session) == Some(&observed) {
                retry.remove(session);
            }
        }
    }
}

struct OwnerPrincipal(Option<crate::management::users::Principal>);

impl OwnerPrincipal {
    fn set() -> Self {
        let previous = crate::management::users::current_principal();
        crate::management::users::set_current_principal(Some(crate::management::users::Principal::Owner));
        Self(previous)
    }
}

impl Drop for OwnerPrincipal {
    fn drop(&mut self) {
        crate::management::users::set_current_principal(self.0.take());
    }
}

/// Re-run the ordinary route for `head` (its session lane is held).
fn deliver(
    context: ManagementRequestContext,
    head: &Pending,
    inspection: Option<Inspection>,
    reservation: &super::session_coordination::OperationReservation<'_>,
) -> anyhow::Result<()> {
    // Records are written only for the authenticated owner (requested_mode).
    let mut detail = InputStep::WorkerRegistry.enter();
    let _principal = OwnerPrincipal::set();
    let _owner_input = crate::management::users::authenticated_owner_input(true);
    ROUTE.with(|stage| stage.set(RouteStage::Pending));
    let events = super::repository::management_v2_repository()?;
    let registry = (context.load_registry)()?;
    detail.next(InputStep::WorkerSession);
    let session = match super::session::online_submit_resource(
        &head.session, &registry, context.load_runtime_status, false,
    )? {
        Some(session) => Some(session),
        None if inspection.as_ref().is_some_and(Result::is_err) =>
            super::session::session_resource_with_visibility(
                &head.session, &registry, context.load_runtime_status, events,
                super::session::SessionView::RejectedIngress,
            )?,
        None => super::session::session_resource_including_hidden(
            &head.session, &registry, context.load_runtime_status, events,
        )?,
    };
    let Some(session) = session else {
        return finish_failed(head, &[DISPATCHING], "session_not_found", "the cutex session no longer exists on this host", false);
    };
    detail.next(InputStep::WorkerAuthorize);
    if let Err(error) = super::server::check_workspace_request(&head.session, head.method(), true) {
        return dispatch_error(head, &error, false);
    }
    let authorized = match sender_still_owner(head) {
        Ok(authorized) => authorized,
        Err(error) => return dispatch_error(head, &error, false),
    };
    if !authorized {
        return finish_failed(head, &[DISPATCHING], "owner_authorization_revoked",
            "the device that sent this message no longer acts as the owner; it was not sent", false);
    }
    let _sender = match super::owner_interrupt_ingress::enter_sender(
        &head.session, head.method(), &head.params, head.client_token_id.as_deref(),
    ) {
        Ok(sender) => sender,
        Err(error) => return dispatch_error(head, &error, false),
    };
    // Only a recorded disposal ends the identity for good; an unreadable
    // disposition store sends nothing and retries (within the 60 s budget).
    if head.method() == SUBMIT {
        match super::input_disposal::requested(&head.session, &head.client_user_message_id) {
            Ok(true) => return finish_failed(head, &[DISPATCHING], "input_disposed",
                "the owner disposed of this message; it was not sent", false),
            Ok(false) => {}
            Err(error) => {
                let _ = error;
                super::owner_held::note_unreadable(&head.session, "ingress disposition");
                head.key().transition(&[DISPATCHING], RECEIVED,
                    Some(&json!({"lastCode": "disposition_unavailable"})))?;
                defer(&head.session);
                return Ok(());
            }
        }
    }
    if head.thread_id.is_empty() {
        return finish_failed(head, &[DISPATCHING], "session_offline",
            "the session had no bound native thread at receipt; nothing was sent", false);
    }
    if session.pointer("/native/threadId").and_then(Value::as_str) != Some(head.thread_id.as_str()) {
        return finish_failed(head, &[DISPATCHING], "thread_changed",
            "the session is bound to another native thread now; the message was not sent", false);
    }
    // A Stop after this input arrived parks it (paused queue), as for held
    // owner input: it never starts a turn by itself.
    detail.next(InputStep::WorkerStop);
    if super::queue_pause::recover_after_stop(&as_held(head), Some(head))
        .map_err(|error| anyhow::anyhow!("{}: {}", error.code, error.message))?
    {
        mark_parked(head)?;
        return Ok(());
    }
    detail.next(InputStep::SessionGate);
    // The offline route deliberately converts ordinary submits to queue
    // requests. It must never remove an interrupt or turn precondition.
    if head.turn_bound() && session.pointer("/runtime/appServerConnected") != Some(&Value::Bool(true)) {
        return finish_failed(head, &[DISPATCHING], "turn_conflict",
            "the selected turn is no longer connected; nothing was sent", false);
    }
    if head.method() == SUBMIT {
        detail.next(InputStep::ImageStage);
        let token = head.client_token_id.as_deref();
        if let Some(inspection) = inspection {
            let proof = match inspection.and_then(|proof| {
                proof.confirm(&head.session, &head.params, token)?;
                Ok(proof)
            }) {
                Ok(proof) => proof,
                Err(error) => return dispatch_error(head, &error, false),
            };
            DISPATCH.with(|key| key.borrow_mut().as_mut().expect("dispatch scope").images = Some(proof));
        } else if needs_inspection(head) {
            anyhow::bail!("attachment inspection missing");
        } else if let Err(error) = super::owner_ingress_media::revalidate(&head.session, &head.params, token) {
            return dispatch_error(head, &error, false);
        }
    }
    detail.next(InputStep::WorkerRoute);
    // As the HTTP route: an owner submit cancels pending quota continuation
    // and model-overload retries, under the current session capability.
    if let Some(reason) = super::quota_continue::cancels_pending(head.method()) {
        super::quota_continue::cancel_default(&head.session, reason);
    }
    let result = if head.interrupt_selection() {
        super::owner_interrupt_ingress::dispatch(context, events, head, head.method(), &session, reservation)
    } else {
        let request = super::server::ValidatedCutexRequest {
            request_id: head.management_request_id.clone(),
            method: SUBMIT.into(),
            params: route_params(&head.params),
        };
        super::model_overload_retry::dispatch_after_cancel_with_reservation(
            &head.session, SUBMIT, Some(reservation), || {
                // Reuse only zero-wait reader handles for this owner submission.
                // Every gate still takes a fresh committed snapshot.
                crate::store::admission_read::with_admission_readers(|| {
                    super::offline_submit::dispatch_owner_submit(
                        events, context, Some(crate::management::control_plane::HumanManagementPrincipal::authenticated()),
                        &head.session, &session, &request,
                    )
                })
            })
    };
    detail.next(InputStep::WorkerSettle);
    let stage = ROUTE.with(|stage| stage.replace(RouteStage::Pending));
    match result {
        Ok(result) => {
            if let Some(disposition) = result.get("disposition").and_then(Value::as_str)
                .filter(|_| super::server::owner_message_landed(&result))
            {
                crate::asks::control::owner_message_release_pause(&head.session, disposition);
            }
            hand_off(head, &result)?;
        }
        Err(error) if stage == RouteStage::Accepted && !error.outcome_unknown => {
            finish_failed(head, &[DISPATCHING], &error.code, &error.message, error.retryable)?;
        }
        Err(error) => dispatch_error(head, &error, stage != RouteStage::Pending)?,
    }
    detail.next(InputStep::WorkerRetry);
    prune_retry(retry_after(), &head.session, has_open);
    Ok(())
}

fn dispatch_error(head: &Pending, error: &super::user_input::UserInputExecutionError, accepted: bool) -> anyhow::Result<()> {
    use crate::asks::pause_admission::{ADMISSION_BUSY_CODE, HOST_BUSY_REASON};
    // Other causes (e.g. pa_lifecycle_busy) share the code. An uncertain
    // operation was possibly sent, so never infer a retry from it.
    let busy = !error.outcome_unknown && error.code == ADMISSION_BUSY_CODE
        && error.details["reason"] == HOST_BUSY_REASON;
    if head.method() == INTERRUPT {
        // Only the selection handler can authorize an interrupt. An error
        // cannot be interpreted as permission to interrupt a second time.
        let state = if error.outcome_unknown { UNCERTAIN } else { FAILED };
        if head.key().transition(&[DISPATCHING], state,
            Some(&json!({"code":error.code, "message":error.message, "outcomeUnknown":error.outcome_unknown})))? {
            interrupt_failure(head, &error.code, &error.message, error.outcome_unknown);
        }
        return Ok(());
    }
    if accepted || error.outcome_unknown {
        let state = if error.outcome_unknown { UNCERTAIN } else { FAILED };
        // Never retried from here. But the permanent `input_disposed` (a
        // same-id resubmit is refused) needs this message's own recorded
        // disposal: a read error, or another message of the batch disposed,
        // leaves the id open to an owner resubmit.
        let code = if !error.outcome_unknown && error.code == "input_disposed"
            && !matches!(super::input_disposal::requested(&head.session, &head.client_user_message_id), Ok(true))
        {
            "disposition_unavailable"
        } else {
            error.code.as_str()
        };
        if head.key().transition(&[DISPATCHING], state,
            Some(&json!({"code": code, "stage": error.stage, "outcomeUnknown": error.outcome_unknown})))? && busy {
            ingress_busy(&head.management_request_id, IngressBusy::Failed);
        }
        return Ok(());
    }
    let expired = Utc::now() - head.received_at >= chrono::Duration::from_std(DISPATCH_BUDGET).expect("budget");
    // A failed sidecar read is not proof of disposal. Never retry a
    // possibly accepted send (handled above), or a confirmed disposal.
    let retryable = if error.code == "input_disposed" {
        !super::input_disposal::requested(&head.session, &head.client_user_message_id).unwrap_or(false)
    } else {
        error.retryable
    };
    if retryable && !expired && !head.turn_bound() {
        let mut outcome = json!({"lastCode": error.code});
        if busy { outcome["lastHostBusy"] = json!(true); }
        if head.key().transition(&[DISPATCHING], RECEIVED, Some(&outcome))? {
            defer(&head.session);
            if busy { ingress_busy(&head.management_request_id, IngressBusy::Retry); }
        }
        return Ok(());
    }
    let code = if retryable && expired { super::owner_held::ADMISSION_TIMEOUT_CODE } else { error.code.as_str() };
    fail_dispatch(head, &[DISPATCHING], code, &error.message, retryable, Some(busy))
}

fn hand_off(head: &Pending, result: &Value) -> anyhow::Result<()> {
    // Only the winner can report this dispatch. A replay, sweep or repeated
    // callback must not turn an already committed outcome into a second event.
    let outcome = if head.method() == INTERRUPT {
        result.clone()
    } else {
        json!({"disposition": result.get("disposition"), "heldBy": result.get("heldBy")})
    };
    if head.key().transition(&[DISPATCHING], HANDED_OFF, Some(&outcome))?
    {
        super::control_timing::http::ingress_result(result);
    }
    Ok(())
}

fn sender_still_owner(head: &Pending) -> Result<bool, super::user_input::UserInputExecutionError> {
    super::owner_ingress_media::check_token(head.client_token_id.as_deref(),
        head.method() == INTERRUPT || super::owner_ingress_media::requires_full(&head.params))
}

/// The route never accepted the input: publish a visible failure (nothing was sent).
fn finish_failed(head: &Pending, from: &[&str], code: &str, message: &str, retryable: bool) -> anyhow::Result<()> {
    fail_dispatch(head, from, code, message, retryable, None)
}

enum EvidenceCause { Interrupted, StopParking, Expired }

fn settle_evidence(key: ReceiptKey<'_>, from: &[&str], cause: EvidenceCause) -> anyhow::Result<bool> {
    let parking = matches!(cause, EvidenceCause::StopParking);
    // The route may already own the input even when ingress still says
    // received. A failed evidence read must not become proof of non-delivery.
    use super::user_input::{user_input_repository, InputDelivery};
    let (queued, delivery) = user_input_repository()?.ingress_evidence(key.session, key.id)?;
    let reason = match delivery {
        Some(InputDelivery::Accepted { .. }) => {
            return key.transition(from, HANDED_OFF, Some(&json!({"reason": "expiredAfterDelivery"}))).map(|_| true);
        }
        _ if parking => Some("interruptedStopParking"),
        _ if queued => Some("queuedBeforeSettlement"),
        Some(_) if matches!(cause, EvidenceCause::Interrupted) => Some("interruptedAfterSending"),
        Some(_) => Some("expiredAfterSending"),
        None => None,
    };
    if let Some(reason) = reason {
        if super::input_ledger::enabled() { mirror_open(key.session, key.id, MirrorRequest::Settlement { sequence: key.sequence }); }
        if key.transition(from, UNCERTAIN, Some(&json!({"reason": reason, "outcomeUnknown": true})))? {
            note_uncertain(key.session, key.id, parking || queued);
        }
        return Ok(true);
    }
    Ok(false)
}

fn interrupt_failure(head: &Pending, code: &str, message: &str, unknown: bool) {
    super::owner_interrupt_ingress::failed(
        &head.session, &head.management_request_id, &head.params, code, message, unknown,
    );
}

fn fail_dispatch(head: &Pending, from: &[&str], code: &str, message: &str, retryable: bool,
    current_busy: Option<bool>) -> anyhow::Result<()> {
    if head.method() == INTERRUPT {
        if head.key().transition(from, FAILED, Some(&json!({"code":code, "message":message})))? {
            interrupt_failure(head, code, message, false);
        }
        return Ok(());
    }
    if settle_evidence(head.key(), from, EvidenceCause::Expired)? {
        return Ok(());
    }
    let fence = identity_fence(&head.session, &head.client_user_message_id);
    let _projection = fence.wait_for_projection();
    // Admission can fail before the asynchronous mirror gets CPU. Create
    // the record while the open sequence is still fenced, then fail it.
    if super::input_ledger::enabled() {
        mirror_locked(&head.session, &head.client_user_message_id, Some(head.sequence));
    }
    let Some(committed) = commit_transition(head.key(), from, FAILED,
        Some(&json!({"code": code})))? else {
        return Ok(()); // Another path settled it first; no failure is published.
    };
    // A current error overrides any older retry. The ledger and event writes
    // below can fail independently after the ingress transition has committed.
    if current_busy.unwrap_or(committed.after_host_busy) {
        let stage = if code == super::owner_held::ADMISSION_TIMEOUT_CODE {
            IngressBusy::Expired
        } else { IngressBusy::Failed };
        ingress_busy(&head.management_request_id, stage);
    }
    let timeout = code == super::owner_held::ADMISSION_TIMEOUT_CODE;
    super::input_ledger_owner::ingress_failed(&head.session, &head.client_user_message_id, timeout);
    close_stop_projection(head, timeout);
    drop(_projection);
    publish_failed(head, code, message, retryable, false)
}

// Waiting queue rows normally survive a failed send. A retained ingress
// receipt rejected on resume has no queue row and no other worker to end it.
fn close_stop_projection(head: &Pending, timeout: bool) {
    use super::input_ledger as ledger;
    if !ledger::enabled() { return }
    let Ok(store) = ledger::default_ledger() else { return };
    let Ok(mut read) = store.get(&head.session, std::slice::from_ref(&head.client_user_message_id)) else { return };
    let Some(row) = read.records.pop() else { return };
    if row.kind == ledger::InputKind::Owner && row.state == ledger::InputState::Waiting
        && row.reason.as_deref() == Some("stopHold")
    {
        ledger::record(&head.session, &head.client_user_message_id, ledger::Expect::rev(row.rev),
            ledger::Next::failed(if timeout { "admission_timeout" } else { "notDelivered" }));
    }
}

/// The `cutex/userInput/failed` event of a record that never reached the
/// route (or became uncertain outside it).
fn publish_failed(head: &Pending, code: &str, message: &str, retryable: bool, outcome_unknown: bool) -> anyhow::Result<()> {
    // Attachment route errors use camelCase. Keep the receipt code intact
    // but satisfy the failed event's lower_snake_case schema.
    let code = match code {
        "attachmentUnavailable" => "attachment_unavailable",
        "attachmentTooLarge" => "attachment_too_large",
        "attachmentUnsupportedFormat" => "attachment_unsupported_format",
        "attachmentUploadRequired" => "attachment_upload_required",
        "tooManyAttachments" => "too_many_attachments",
        code => code,
    };
    let events = super::repository::management_v2_repository()?;
    events.append(super::model::PendingEvent {
        cutex_session_id: head.session.clone(),
        host_id: crate::platform::host::current_host_name(),
        source: super::model::EventSource::Cutex,
        schema: None,
        correlation: super::model::EventCorrelation {
            thread_id: Some(head.thread_id.clone()),
            client_user_message_id: Some(head.client_user_message_id.clone()),
            management_request_id: Some(head.management_request_id.clone()),
            ..Default::default()
        },
        native: None,
        cutex: Some(super::model::CutexMessage {
            method: "cutex/userInput/failed".into(),
            params: json!({
                "managementRequestId": head.management_request_id,
                "clientUserMessageId": head.client_user_message_id,
                "origin": head.params["origin"],
                "input": head.params["input"],
                "stage": "admission",
                "error": {
                    "source": "cutex",
                    "code": code,
                    "message": message,
                    "retryable": retryable,
                    "details": { "reason": HELD_BY, "receivedAt": head.received_at.to_rfc3339(), "outcomeUnknown": outcome_unknown },
                },
                "failedAt": Utc::now().to_rfc3339(),
            }),
        }),
    })?;
    Ok(())
}

#[cfg(test)]
thread_local! {
    // Only the next job submitted by the in-process HTTP fixture on this thread.
    pub(super) static NEXT_MIRROR_DONE: std::cell::Cell<Option<std::sync::mpsc::SyncSender<()>>> =
        const { std::cell::Cell::new(None) };
}

// The receipt is already durable. A full queue never blocks HTTP and never
// owns delivery. Point reads and the dispatcher repair any missed projection.
struct MirrorJob {
    timing: super::control_timing::http::input::MirrorTrace,
    session: String,
    id: String,
    sequence: i64,
    #[cfg(test)]
    selection: Option<crate::config::instance::Selection>,
    #[cfg(test)]
    done: Option<std::sync::mpsc::SyncSender<()>>,
}

type MirrorSender = std::sync::mpsc::SyncSender<MirrorJob>;

fn mirror_queue() -> &'static Mutex<Option<MirrorSender>> {
    static QUEUE: OnceLock<Mutex<Option<MirrorSender>>> = OnceLock::new();
    QUEUE.get_or_init(Default::default)
}

fn spawn_mirror() -> Option<MirrorSender> {
    let (sender, receiver) = std::sync::mpsc::sync_channel::<MirrorJob>(1024);
    std::thread::Builder::new().name("cutex-owner-ingress-mirror".into()).spawn(move || {
        for job in receiver {
            // Test instance selection is thread-local. Keep the worker on
            // the submitting fixture's database for the duration of this job.
            #[cfg(test)]
            let _selection = job.selection.map(crate::config::instance::scoped_test_selection);
            let _timing = job.timing.enter();
            mirror_open(&job.session, &job.id, Some(job.sequence));
            #[cfg(test)]
            if let Some(done) = job.done { let _ = done.try_send(()); }
        }
    }).ok()?;
    Some(sender)
}

pub(super) fn schedule_mirror(session: &str, id: &str, sequence: i64) {
    let existing = mirror_queue().lock().ok().and_then(|queue| queue.clone());
    let sender = match existing {
        Some(sender) => sender,
        None => {
            let Some(new) = spawn_mirror() else { return };
            let Ok(mut queue) = mirror_queue().lock() else { return };
            queue.get_or_insert(new).clone()
        }
    };
    #[cfg(test)]
    let done = NEXT_MIRROR_DONE.take();
    let job = MirrorJob {
        timing: super::control_timing::http::input::MirrorTrace::capture(),
        session: session.into(), id: id.into(), sequence,
        #[cfg(test)] selection: done.as_ref().map(|_| crate::config::instance::selected().unwrap()),
        #[cfg(test)] done,
    };
    let _ = sender.try_send(job);
}

/// Point reads repair missing mirrors and previously failed owner records.
/// True means an open receipt was found and the caller should read again.
pub fn repair_mirror(session: &str, client_user_message_id: &str) -> bool {
    mirror_open(session, client_user_message_id, None)
}

enum MirrorRequest {
    External(Option<i64>),
    // Only the lane holder repairs before an uncertain transition.
    Settlement { sequence: i64 },
}

impl From<Option<i64>> for MirrorRequest {
    fn from(expected: Option<i64>) -> Self { Self::External(expected) }
}

fn mirror_open(session: &str, id: &str, request: impl Into<MirrorRequest>) -> bool {
    let fence = identity_fence(session, id);
    let mut detail = InputStep::MirrorWait.enter();
    let (expected, mode) = match request.into() {
        MirrorRequest::External(expected) => (expected, ProjectionMode::Mirror { expected }),
        MirrorRequest::Settlement { sequence } => (Some(sequence), ProjectionMode::Wait),
    };
    let Some(_projection) = IdentityFence::project(&fence, mode) else { return false };
    #[cfg(test)]
    if let Some(hook) = tests::MIRROR_ACQUIRED.take() { hook(); }
    detail.next(InputStep::MirrorApply);
    mirror_locked(session, id, expected)
}

fn mirror_locked(session: &str, id: &str, expected: Option<i64>) -> bool {
    use super::input_ledger as ledger;
    let Ok(Some((text, turn_running, legacy_held, proof, stopped, offline))) = with_db(|db| Ok(db.query_row(
        "SELECT params, turn_running, legacy_held, prior_failure, stop_held, offline FROM owner_ingress WHERE session=?1 AND client_user_message_id=?2 AND state IN ('received','dispatching')
         AND (?3 IS NULL OR seq=?3)",
        params![session, id, expected],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?, r.get::<_, bool>(2)?, r.get::<_, Option<String>>(3)?, r.get::<_, bool>(4)?, r.get::<_, bool>(5)?))
    ).optional()?)) else { return false };
    if !ledger::enabled() { return false; }
    let Ok(params) = serde_json::from_str(&text) else { return false };
    let Ok(parsed) = parse_plain(&params) else { return false };
    if parsed.client_user_message_id != id { return false; }
    let project_stop = || {
        if !stopped { return }
        // This item remains owned by ingress. Show why it is waiting, but
        // never reopen a failed, disposed, sending or already accepted row.
        let Ok(store) = ledger::default_ledger() else { return };
        let Ok(mut snapshot) = store.get(session, &[id.to_owned()]) else { return };
        let Some(row) = snapshot.records.pop() else { return };
        if row.kind == ledger::InputKind::Owner
            && matches!(row.state, ledger::InputState::Received | ledger::InputState::Held | ledger::InputState::Waiting)
            && row.reason.as_deref() != Some("stopHold")
        {
            ledger::record(session, id, ledger::Expect::rev(row.rev),
                ledger::Next::waiting("stopHold").surface(ledger::Surface::NextUp));
        }
    };
    if let Some(proof) = proof {
        let Ok((epoch, rev)) = serde_json::from_str::<(String, u64)>(&proof) else { return false };
        let Ok(ledger) = ledger::default_ledger() else { return false };
        match ledger.mirror_resend(session, id, &epoch, rev) {
            Ok(change) => { let _ = ledger::publish(&change); project_stop(); return true; }
            Err(ledger::LedgerError::Conflict { current_rev }) if current_rev != 0 => { project_stop(); return true; }
            Err(ledger::LedgerError::Conflict { .. }) => {}
            Err(_) => return false,
        }
    }
    super::input_ledger_owner::ingress_received(session, &parsed, (!offline).then_some(turn_running), legacy_held);
    project_stop();
    true
}

/// Rollback preflight (services stopped): owner input an older build could
/// not see. Received / dispatching records are not yet with the ordinary
/// route; an uncertain record counts too unless C-010 (which older builds
/// read) keeps its `sending` / `unknown` evidence. Read-only on this store.
pub fn rollback_blockers_at(home: &std::path::Path) -> anyhow::Result<usize> {
    let root = home.join("runtime").join("management-v2");
    let file = root.join(DATABASE_FILE);
    if !file.try_exists()? {
        return Ok(0);
    }
    let db = Connection::open_with_flags(&file, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(Duration::from_secs(2))?;
    let open: i64 = db.query_row(
        "SELECT COUNT(*) FROM owner_ingress WHERE state IN ('received','dispatching')", [], |row| row.get(0))?;
    // Every uncertain record, in pages by sequence.
    let mut uncertain = Vec::new();
    let mut after = 0i64;
    loop {
        let mut statement = db.prepare(
            "SELECT seq, session, client_user_message_id FROM owner_ingress WHERE state='uncertain' AND seq > ?1
             ORDER BY seq LIMIT 1024")?;
        let page = statement.query_map(params![after], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?,
            row.get::<_, String>(2)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
        let Some((last, ..)) = page.last() else { break };
        after = *last;
        uncertain.extend(page.into_iter().map(|(_, session, id)| (session, id)));
    }
    let mut unproven = 0usize;
    if !uncertain.is_empty() {
        use super::user_input::InputDelivery;
        let evidence = root.join("owner-input.sqlite3").try_exists()?
            .then(|| super::user_input::UserInputRepository::open(&root)).transpose()?;
        for (session, id) in &uncertain {
            let proven = match &evidence {
                Some(repository) => matches!(repository.delivery(session, id)?,
                    Some(InputDelivery::Sending { .. } | InputDelivery::Unknown { .. })),
                None => false,
            };
            unproven += usize::from(!proven);
        }
    }
    Ok(usize::try_from(open).unwrap_or(usize::MAX).saturating_add(unproven))
}

#[cfg(test)]
pub(crate) fn reset_for_test() {
    let old = std::mem::take(&mut *store().lock().unwrap_or_else(|e| e.into_inner()));
    drop(old);
    if let Ok(mut retry) = retry_after().lock() {
        retry.clear();
    }
}

#[cfg(test)]
#[path = "owner_ingress_tests.rs"]
mod tests;

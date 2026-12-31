//! r271 owner admission: owner inputs held while the host authority fence is
//! busy (`owner-admission-held-v1`, desktop design 050 §5).
//!
//! An HTTP submit tries the fence once (no waiting under a session lane). If it
//! is busy and the client opted in (`allowHeld`), the input is recorded here,
//! durably and keyed by `clientUserMessageId`, and the request returns
//! `disposition: "held"` (`heldBy: "hostBusy"`). The dedicated owner admission
//! workers wait for the fence holding no lane, try the session lane, and
//! claim the head. They release the fence before re-running the ordinary
//! route. Every later owner input of that session is held behind it (per
//! session FIFO). An input not admitted within `HELD_BUDGET` fails visibly
//! (`admission_timeout`); it is never resent in another mode.
use std::collections::HashMap;
use std::sync::{Arc, Condvar, LockResult, Mutex, MutexGuard, OnceLock, PoisonError, TryLockError, TryLockResult};
use crate::platform::lock_accounting::runtime::{Timed, Wait};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use super::control_timing::http::{held_change, HeldChange};

/// How long an owner input may wait for the host authority fence.
pub const HELD_BUDGET: Duration = Duration::from_secs(60);
/// One absolute budget for the claimed input's native RPCs, including
/// preparatory or repeated RPCs. These share a deadline, not 30s each.
pub const CLAIM_BUDGET: Duration = Duration::from_secs(30);
pub const HELD_BY_HOST_BUSY: &str = "hostBusy";
pub const ADMISSION_TIMEOUT_CODE: &str = "admission_timeout";
const FILE_NAME: &str = "owner-held-inputs.json";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeldOwnerInput {
    /// Preserves device restrictions across worker hand-off and restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<super::owner_interrupt_ingress::Sender>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub admission:Option<super::input_ledger_owner::SourceAdmission>,
    pub cutex_session_id: String,
    pub client_user_message_id: String,
    pub management_request_id: String,
    pub thread_id: String,
    /// The validated `cutex/userInput/submit` params (re-parsed on admission).
    pub params: Value,
    pub claude_backend: bool,
    pub held_by: String,
    pub held_since: String,
    pub deadline: String,
    /// The original HTTP request created this identity. Older held rows
    /// have no such proof and take the full history path.
    #[serde(default)]
    pub fresh_ingress: bool,
    /// Taken by the worker (lane + fence held). An expired claim is never
    /// timed out underneath the worker; a restart re-runs it, and the C-010
    /// delivery record of the identity decides whether it was already sent.
    #[serde(default, skip_serializing)]
    pub claimed: bool,
    #[serde(skip)]
    claimed_at: Option<DateTime<Utc>>,
    // Both workers honor the same head's cooldown. It has no durable
    // authority: restart retries the original identity and deadline.
    #[serde(skip)]
    retry: Option<(Instant, Duration)>,
    /// Who held it: `Some(true)` the owner (or root), `Some(false)` a
    /// shared-access user. Always written. A record without it (written
    /// before r289) is not proven owner: when it lands it is delivered as
    /// usual but does not lift the owner's delegation pause or stop hold.
    #[serde(default)]
    pub owner_authorized: Option<bool>,
}

impl HeldOwnerInput {
    pub fn new(
        cutex_session_id: &str,
        client_user_message_id: &str,
        management_request_id: &str,
        thread_id: &str,
        params: Value,
        claude_backend: bool,
        now: DateTime<Utc>,
    ) -> Self {
        let deadline = now + chrono::Duration::from_std(HELD_BUDGET).expect("held budget");
        Self {
            sender: super::owner_interrupt_ingress::sender(cutex_session_id),
            admission:super::input_ledger_owner::source_admission(cutex_session_id,client_user_message_id),
            cutex_session_id: cutex_session_id.into(),
            client_user_message_id: client_user_message_id.into(),
            management_request_id: management_request_id.into(),
            thread_id: thread_id.into(),
            params,
            claude_backend,
            held_by: HELD_BY_HOST_BUSY.into(),
            held_since: now.to_rfc3339(),
            deadline: deadline.to_rfc3339(),
            fresh_ingress: false,
            claimed: false,
            claimed_at: None,
            retry: None,
            owner_authorized: Some(crate::management::users::caller_is_owner()),
        }
    }

    /// Landing this input may act as the owner's message (fail-closed for
    /// records without provenance).
    pub fn proven_owner(&self) -> bool {
        self.owner_authorized == Some(true)
    }

    pub fn expired(&self, now: DateTime<Utc>) -> bool {
        DateTime::parse_from_rfc3339(&self.deadline)
            .map(|at| at <= now)
            .unwrap_or(true)
    }

    fn defer(&mut self, now: Instant) {
        super::control_timing::admission::Reason::HeldRetry.count();
        let delay = self.retry.map_or(Duration::from_millis(50), |(_, previous)| {
            (previous * 2).min(Duration::from_millis(800))
        });
        super::control_timing::admission::Phase::HeldBackoff.observe(delay);
        self.retry = Some((now + delay, delay));
    }

    fn wait_left(&self, now: Instant) -> Duration {
        self.retry.map_or(Duration::ZERO, |(at, _)| at.saturating_duration_since(now))
    }
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
struct HeldFile {
    #[serde(default)]
    inputs: Vec<HeldOwnerInput>,
}

struct Store {
    file: Option<Arc<HeldFile>>,
}

// All reads, claims, publications and diagnostic tries share this lock.
// Attribute each acquisition to its caller, including poisoned acquisitions.
struct SnapshotMutex(Mutex<Store>);
type SnapshotGuard<'a> = Timed<MutexGuard<'a, Store>>;
const SNAPSHOT_LOCK: &str = "owner_held_snapshot";

impl SnapshotMutex {
    #[track_caller]
    fn lock(&self) -> LockResult<SnapshotGuard<'_>> {
        let wait = Wait::start();
        match self.0.lock() {
            Ok(guard) => Ok(wait.guard(guard, SNAPSHOT_LOCK)),
            Err(error) => Err(PoisonError::new(wait.guard(error.into_inner(), SNAPSHOT_LOCK))),
        }
    }

    #[track_caller]
    fn try_lock(&self) -> TryLockResult<SnapshotGuard<'_>> {
        let wait = Wait::start();
        match self.0.try_lock() {
            Ok(guard) => Ok(wait.guard(guard, SNAPSHOT_LOCK)),
            Err(TryLockError::WouldBlock) => Err(TryLockError::WouldBlock),
            Err(TryLockError::Poisoned(error)) => Err(TryLockError::Poisoned(
                PoisonError::new(wait.guard(error.into_inner(), SNAPSHOT_LOCK)),
            )),
        }
    }
}

fn store() -> &'static (SnapshotMutex, Condvar) {
    static STORE: OnceLock<(SnapshotMutex, Condvar)> = OnceLock::new();
    STORE.get_or_init(|| (SnapshotMutex(Mutex::new(Store { file: None })), Condvar::new()))
}

// Management's instance file lock excludes concurrent daemons. A replacement
// in progress pins its immutable base snapshot until the outcome is known.
// The mutex is only for hand-off. It never spans file IO or JSON encoding.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Publication { Idle, Writing, Poisoned }

static WRITER: Mutex<Publication> = Mutex::new(Publication::Idle);
static PUBLISHED: Condvar = Condvar::new();
type WriterGuard = crate::platform::lock_accounting::runtime::Timed<std::sync::MutexGuard<'static, Publication>>;

#[track_caller]
fn lock_writer() -> anyhow::Result<WriterGuard> {
    let wait = crate::platform::lock_accounting::runtime::Wait::start();
    WRITER.lock().map(|g| wait.guard(g, "owner_held_writer"))
        .map_err(|_| anyhow::anyhow!("owner held writer poisoned"))
}

fn begin_publication() -> anyhow::Result<Publishing> {
    let mut writer = lock_writer()?;
    while *writer == Publication::Writing {
        let crate::platform::lock_accounting::runtime::Timed(guard, timer) = writer;
        drop(timer);
        let wait = crate::platform::lock_accounting::runtime::Wait::start();
        writer = PUBLISHED.wait(guard).map(|g| wait.guard(g, "owner_held_writer"))
            .map_err(|_| anyhow::anyhow!("owner held writer poisoned"))?;
    }
    anyhow::ensure!(*writer == Publication::Idle, "owner held writer poisoned");
    *writer = Publication::Writing;
    Ok(Publishing)
}

fn try_begin_publication() -> anyhow::Result<Option<Publishing>> {
    let wait = crate::platform::lock_accounting::runtime::Wait::start();
    let mut writer = match WRITER.try_lock() {
        Ok(guard) => wait.guard(guard, "owner_held_writer"),
        Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
        Err(std::sync::TryLockError::Poisoned(_)) => anyhow::bail!("owner held writer poisoned"),
    };
    anyhow::ensure!(*writer != Publication::Poisoned, "owner held writer poisoned");
    if *writer == Publication::Writing { return Ok(None); }
    *writer = Publication::Writing;
    Ok(Some(Publishing))
}

struct Publishing;
impl Drop for Publishing {
    fn drop(&mut self) {
        // Panic poisons WRITER rather than allowing further sends against
        // an uncertain disk state. Normal errors go through publish_replacement.
        if let Ok(mut writer) = lock_writer() {
            *writer = if std::thread::panicking() { Publication::Poisoned } else { Publication::Idle };
            PUBLISHED.notify_all();
        }
    }
}

fn path() -> anyhow::Result<std::path::PathBuf> {
    Ok(crate::config::paths::runtime_dir()?
        .join("management-v2")
        .join(FILE_NAME))
}

fn with_file<T>(action: impl FnOnce(&mut Arc<HeldFile>) -> T) -> anyhow::Result<T> {
    let (lock, _) = store();
    let mut loaded = None;
    loop {
        let mut guard = lock
            .lock()
            .map_err(|_| anyhow::anyhow!("owner held inputs poisoned"))?;
        if guard.file.is_none() {
            guard.file = loaded.take();
        }
        if let Some(file) = &mut guard.file {
            return Ok(action(file));
        }
        drop(guard);
        let path = path()?;
        #[cfg(test)]
        provenance_tests::observe_io(&path, "read");
        loaded = Some(Arc::new(match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => HeldFile::default(),
            Err(error) => return Err(error.into()),
        }));
        // A concurrent cold reader may already have loaded or even updated
        // the queue. Only install our snapshot if the cache is still empty.
    }
}

fn edit_file<T>(action: impl FnOnce(&mut HeldFile) -> T) -> anyhow::Result<T> {
    // Warm up before reserving publication. Claim attempts never wait for an
    // editor, and readers can use the committed snapshot during replacement.
    with_file(|_| ())?;
    edit_reserved(begin_publication()?, action)
}

fn edit_reserved<T>(publishing: Publishing, action: impl FnOnce(&mut HeldFile) -> T) -> anyhow::Result<T> {
    let original = with_file(|file| file.clone())?;
    let mut updated = (*original).clone();
    let result = action(&mut updated);
    if updated == *original {
        return Ok(result);
    }
    let path = path()?;
    #[cfg(test)]
    provenance_tests::observe_io(&path, "write");
    let replacement = crate::config::atomic::write_private_pretty_json_atomic(&path, &updated, "owner held inputs");
    publish_replacement(publishing, updated, replacement.map(|()| true))?;
    Ok(result)
}

/// A failed rename leaves the old file authoritative. After a successful
/// rename the new file is visible even if the subsequent directory sync
/// fails. Install that exact snapshot but return the error to the caller.
fn replacement_visible(replacement: &anyhow::Result<bool>) -> bool {
    match replacement {
        Ok(committed) => *committed,
        Err(error) => error.is::<crate::config::atomic::Replaced>(),
    }
}

fn publish_replacement(
    publishing: Publishing, updated: HeldFile, replacement: anyhow::Result<bool>,
) -> anyhow::Result<bool> {
    if replacement_visible(&replacement) {
        let updated = Arc::new(updated);
        let mut state = store().0.lock().map_err(|_| anyhow::anyhow!("owner held inputs poisoned"))?;
        state.file = Some(updated);
        drop(state);
        drop(publishing);
        store().1.notify_all();
    }
    replacement
}

// Thread-local opt-in of the current submit (`allowHeld`): only clients that
// understand `disposition: "held"` get it; others keep `queuedReason: hostBusy`.
// Carries the session's `claude_backend` for the held record.
thread_local! {
    static ALLOW_HELD: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

pub fn with_allow_held<T>(allow: bool, claude_backend: bool, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<bool>);
    impl Drop for Restore {
        fn drop(&mut self) {
            ALLOW_HELD.with(|flag| flag.set(self.0));
        }
    }
    let _restore = Restore(ALLOW_HELD.with(|flag| flag.replace(allow.then_some(claude_backend))));
    run()
}

pub fn allow_held() -> bool {
    ALLOW_HELD.with(|flag| flag.get().is_some())
}

pub fn held_claude_backend() -> bool {
    ALLOW_HELD.with(|flag| flag.get().unwrap_or(false))
}

/// Record `input` (idempotent by session + clientUserMessageId). Returns the
/// stored record, which is the earlier one for a repeated identity.
pub fn hold(input: HeldOwnerInput) -> anyhow::Result<HeldOwnerInput> {
    super::input_disposal::check(&input.cutex_session_id,[input.client_user_message_id.as_str()])?;
    edit_file(|file| {
        if let Some(existing) = file.inputs.iter().find(|held| {
            held.cutex_session_id == input.cutex_session_id
                && held.client_user_message_id == input.client_user_message_id
        }) {
            return existing.clone();
        }
        file.inputs.push(input.clone());
        input
    })
}

pub fn find(session: &str, client_user_message_id: &str) -> anyhow::Result<Option<HeldOwnerInput>> {
    with_file(|file| {
        file.inputs
            .iter()
            .find(|held| {
                held.cutex_session_id == session
                    && held.client_user_message_id == client_user_message_id
            })
            .cloned()
    })
}

/// Whether `session` has held owner input (later owner input queues behind it).
pub fn has_session(session: &str) -> anyhow::Result<bool> {
    with_file(|file| {
        file.inputs
            .iter()
            .any(|held| held.cutex_session_id == session)
    })
}

static PENDING_ADMISSION: std::sync::LazyLock<Mutex<HashMap<String, usize>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

pub struct PendingAdmission<'a>(&'a str);

impl Drop for PendingAdmission<'_> {
    fn drop(&mut self) {
        let mut pending = PENDING_ADMISSION.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let count = pending.get_mut(self.0).expect("pending admission exists");
        *count -= 1;
        if *count == 0 {
            pending.remove(self.0);
        }
    }
}

/// Bridge the interval between cancelling a lane ticket and persisting the
/// owner input. No file I/O is performed while holding this counter lock.
pub fn pending_admission(session: &str) -> PendingAdmission<'_> {
    let mut pending = PENDING_ADMISSION.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    *pending.entry(session.to_owned()).or_default() += 1;
    PendingAdmission(session)
}

/// What C-010 says about a held input whose budget ran out (review-6 B3):
/// the worker may have begun its native send before a restart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpiryEvidence {
    /// The record cannot be read: keep the held input, claim nothing.
    Unreadable,
    /// The durable queue owns both dispatch and settlement after handoff.
    Queued,
    /// No native send began and no queue item exists.
    NotSent,
    /// Native accepted it (into this turn, when known): settled as
    /// deduplicated, without a failure.
    Delivered(Option<String>),
    /// `sending` / `unknown`: an unknown outcome, never resent automatically.
    Unknown,
}

/// A damaged or unreadable owner-input record seen by the held worker or
/// the ingress dispatcher: logged at most once a minute per session and
/// site, without message ids or content.
pub fn note_unreadable(session: &str, site: &'static str) {
    static LAST: OnceLock<Mutex<std::collections::HashMap<(String, &'static str), std::time::Instant>>> = OnceLock::new();
    let now = std::time::Instant::now();
    let due = LAST.get_or_init(Default::default).lock().map(|mut last| {
        let key = (session.to_owned(), site);
        let due = last.get(&key).is_none_or(|at| now.duration_since(*at) >= std::time::Duration::from_secs(60));
        if due {
            last.insert(key, now);
        }
        due
    }).unwrap_or(true);
    if due {
        // No error text: a decode error can quote stored values.
        eprintln!("owner input: {session}: {site}: record unreadable; nothing sent or settled (repeats suppressed for 60 s)");
    }
}

/// How long a held input's unreadable C-010 record is waited for (a
/// transient read failure) before it is settled as an unknown outcome and
/// leaves the held queue (review-7 B6). The record itself is kept.
pub const UNREADABLE_GRACE: Duration = Duration::from_secs(30);

fn unreadable_since() -> &'static Mutex<HashMap<(String, String), Instant>> {
    static SINCE: OnceLock<Mutex<HashMap<(String, String), Instant>>> = OnceLock::new();
    SINCE.get_or_init(Default::default)
}

/// Note one more unreadable read of this held input's record; true once it
/// has stayed unreadable for [`UNREADABLE_GRACE`] (in this process).
pub fn unreadable_past_grace(session: &str, client_user_message_id: &str) -> bool {
    let now = Instant::now();
    unreadable_since().lock().map(|mut since| {
        let first = *since.entry((session.to_owned(), client_user_message_id.to_owned())).or_insert(now);
        now.duration_since(first) >= UNREADABLE_GRACE
    }).unwrap_or(false)
}

/// The record was read (or the input left the queue): forget its grace.
pub fn readable_again(session: &str, client_user_message_id: &str) {
    if let Ok(mut since) = unreadable_since().lock() {
        since.remove(&(session.to_owned(), client_user_message_id.to_owned()));
    }
}

pub fn expiry_evidence(session: &str, client_user_message_id: &str) -> ExpiryEvidence {
    use super::user_input::InputDelivery;
    match super::user_input::user_input_repository().and_then(|repository| repository.ingress_evidence(session, client_user_message_id)) {
        Err(_) => ExpiryEvidence::Unreadable,
        Ok((true, _)) => ExpiryEvidence::Queued,
        Ok((false, None)) => ExpiryEvidence::NotSent,
        Ok((false, Some(InputDelivery::Accepted { turn_id, .. }))) => ExpiryEvidence::Delivered(turn_id),
        Ok((false, Some(InputDelivery::Sending { .. } | InputDelivery::Unknown { .. }))) => ExpiryEvidence::Unknown,
    }
}

pub(crate) fn blocks_delivery(session: &str) -> anyhow::Result<bool> {
    let now = Utc::now();
    with_file(|file| {
        file.inputs.iter().any(|held| {
            held.cutex_session_id == session && (held.claimed || !held.expired(now))
        }) || PENDING_ADMISSION.lock().unwrap_or_else(std::sync::PoisonError::into_inner).contains_key(session)
    }).and_then(|held| Ok(held
        // owner-ingress-v1: received owner input not yet handed to the route
        // also goes first (an unreadable ingress store counts as blocking).
        || (super::owner_ingress::running() && super::owner_ingress::has_open(session).unwrap_or(true))))
}

pub(crate) fn has_claim(session: &str) -> anyhow::Result<bool> {
    with_file(|file| file.inputs.iter().any(|held| held.cutex_session_id == session && held.claimed))
}

pub fn held_for(session: &str) -> anyhow::Result<Vec<HeldOwnerInput>> {
    with_file(|file| {
        file.inputs
            .iter()
            .filter(|held| held.cutex_session_id == session)
            .cloned()
            .collect()
    })
}

/// Sessions whose head input is waiting (not claimed), oldest head first.
pub fn sessions_in_order() -> anyhow::Result<Vec<String>> {
    with_file(|file| {
        let now = Instant::now();
        let mut waiting: Vec<_> = waiting_heads(file)
            .filter(|held| {
                let ready = held.wait_left(now).is_zero();
                if !ready { super::control_timing::admission::Reason::HeldHeadCooling.count(); }
                ready
            }).collect();
        waiting.sort_by(|a, b| a.held_since.cmp(&b.held_since));
        waiting.into_iter().map(|held| held.cutex_session_id.clone()).collect()
    })
}

/// Claim the head input of `session` (the caller holds its lane).
/// The head blocks the session: later inputs wait until it is admitted or expires.
pub fn claim_head(session: &str) -> anyhow::Result<Option<HeldOwnerInput>> {
    // The queue is durable, and C-010 durably reserves delivery before the
    // native call. The claim itself only coordinates workers in this process.
    // Never wait for the queue's disk writer under a session lane.
    use super::control_timing::admission::{Phase, Reason};
    let _claim = Phase::HeldClaim.start();
    let wait = crate::platform::lock_accounting::runtime::Wait::start();
    let writer = match WRITER.try_lock() {
        Ok(guard) => wait.guard(guard, "owner_held_writer"),
        Err(std::sync::TryLockError::WouldBlock) => {
            Reason::HeldWriterBusy.count();
            return Ok(None);
        },
        Err(std::sync::TryLockError::Poisoned(_)) => {
            anyhow::bail!("owner held writer poisoned");
        }
    };
    anyhow::ensure!(*writer != Publication::Poisoned, "owner held writer poisoned");
    if *writer == Publication::Writing {
        Reason::HeldWriterBusy.count();
        return Ok(None);
    }
    let mut guard = match store().0.try_lock() {
        Ok(guard) => guard,
        Err(std::sync::TryLockError::WouldBlock) => {
            Reason::HeldQueueBusy.count();
            return Ok(None);
        },
        Err(std::sync::TryLockError::Poisoned(_)) => {
            anyhow::bail!("owner held inputs poisoned");
        }
    };
    let now = Utc::now();
    let Some(head) = guard.file.as_mut().and_then(Arc::get_mut).and_then(|file| {
        file.inputs.iter_mut().find(|held| held.cutex_session_id == session)
    }) else {
        return Ok(None);
    };
    // An expired head belongs to the expiry thread (visible timeout).
    if head.claimed {
        Reason::HeldAlreadyClaimed.count();
        return Ok(None);
    }
    if head.expired(now) {
        Reason::HeldExpired.count();
        return Ok(None);
    }
    if !head.wait_left(Instant::now()).is_zero() {
        Reason::HeldHeadCooling.count();
        return Ok(None);
    }
    Reason::HeldClaimed.count();
    head.claimed = true;
    head.claimed_at = Some(now);
    Ok(Some(head.clone()))
}

// A Stop handoff publishes the queue event while this thread owns the
// prepared held replacement. The ledger still records queue admission
// normally. Coalesce only the held mirror for this identity: if retirement
// fails it must be written to the surviving source, outside the lane.
struct StopMirror {
    session: String,
    id: String,
    facts: Option<super::input_ledger_owner::SourceAdmission>,
}
thread_local! {
    static STOP_MIRROR: std::cell::RefCell<Option<StopMirror>> = const { std::cell::RefCell::new(None) };
}

struct MirrorScope;
impl Drop for MirrorScope {
    fn drop(&mut self) { STOP_MIRROR.take(); }
}

pub(crate) fn remember_admission(session:&str,id:&str,facts:&super::input_ledger_owner::SourceAdmission)->anyhow::Result<()> {
    if STOP_MIRROR.with(|slot| {
        let mut slot = slot.borrow_mut();
        let Some(mirror) = slot.as_mut().filter(|item| item.session == session && item.id == id) else { return false };
        mirror.facts = Some(facts.clone());
        true
    }) { return Ok(()); }
    let needs=find(session,id)?.is_some_and(|held|held.admission.as_ref()!=Some(facts));
    if !needs{return Ok(());}
    edit_file(|file|if let Some(held)=file.inputs.iter_mut().find(|held|held.cutex_session_id==session&&held.client_user_message_id==id){held.admission=Some(facts.clone());})
}

/// Replace the params of a held input (`cutex/input/interruptSend` while
/// the host fence is busy: re-run it with strategy `interrupt`). Keeps its
/// place, deadline and claim.
pub fn update_params(session: &str, client_user_message_id: &str, params: Value) -> anyhow::Result<()> {
    let sender = super::owner_interrupt_ingress::sender(session);
    edit_file(|file| {
        if let Some(held) = file.inputs.iter_mut().find(|held| {
            held.cutex_session_id == session && held.client_user_message_id == client_user_message_id
        }) {
            if sender.is_some() {
                held.sender = sender;
            }
            held.params = params;
        }
    })
}

/// Remove a finished (admitted, queued, failed or timed out) input.
pub fn finish(session: &str, client_user_message_id: &str) -> anyhow::Result<()> {
    finish_as(session, client_user_message_id, HeldChange::Finished, begin_publication()?)
}

/// Validate an expiry observation from this session. A ticket consumed by
/// any other operation invalidates the evidence, even if the row looks the
/// same again. Never queue behind an operation or an earlier JSON writer.
pub fn finish_expired_if_current(
    held: &HeldOwnerInput, now: DateTime<Utc>, ticket: u64, evidence: ExpiryEvidence,
    settle: impl FnOnce(ExpiryEvidence),
) -> anyhow::Result<()> {
    if held.claimed || !held.expired(now) { return Ok(()); }
    let (session, id) = (held.cutex_session_id.as_str(), held.client_user_message_id.as_str());
    let lane = super::session_coordination::session_lane(session)?;
    // An open receipt belongs to ingress. Do not let a new generation
    // replace a handed-off identity between removal and ledger settlement.
    let fence = super::owner_ingress::identity_fence(session, id);
    let Some(_identity) = fence.begin_retry(session, id)? else { return Ok(()) };
    // The disposal worker must see a remaining source even after the ordinary
    // queue was removed. Do not turn a pending withdrawal into a timeout.
    if super::input_disposal::requested(session, id)? { return Ok(()); }
    // A hint only. Inspect the validated payload before reserving either
    // the writer or the lane, including unreadable or dimensionless images.
    let stop = if evidence == ExpiryEvidence::NotSent {
        let queue = super::user_input::user_input_repository()?;
        (!matches!(super::queue_pause::stop_recovery_plan(held, queue), Ok(None)))
            .then(|| (queue, super::user_input::parse_user_input_submit_params(&held.params)))
    } else { None };
    let Some(publishing) = try_begin_publication()? else { return Ok(()) };
    let original = with_file(|file| file.clone())?;
    // Includes request ID, held_since, deadline, claim, parameters, sender
    // and owner provenance. A refreshed or replaced row survives this pass.
    let Some(index) = original.inputs.iter().position(|row| row == held) else { return Ok(()) };
    let mut updated = (*original).clone();
    updated.inputs.remove(index);
    let path = path()?;
    let bytes = serde_json::to_vec_pretty(&updated)?;
    let mut reservation = None;
    // Temp file creation, private permissions, write and sync happen before
    // the lane try. Keep the final rename and result together so neither a
    // Stop nor a synchronous retry can observe a half-settled identity.
    let mut parked = false;
    let mut deferred = None;
    let committed = crate::config::atomic::write_serialized_private_bytes_if_current(&path, &bytes, || {
        let wait = crate::platform::lock_accounting::runtime::Wait::start();
        let Ok(active) = lane.try_lock() else { return Ok(false) };
        let active = if stop.is_some() {
            wait.guard(active, "held_expiry_stop_lane")
        } else {
            wait.guard(active, "held_expiry_commit_lane")
        };
        if ticket.checked_add(1) != Some(active.0.token()) { return Ok(false); }
        if let Some((queue, params)) = &stop {
            if super::input_disposal::requested(session, id)?
                || !matches!(queue.ingress_evidence(session, id), Ok((false, None))) {
                return Ok(false);
            }
            // The publisher excludes claims and edits. Revalidate the Stop
            // and sender at the transfer, never from the preparation hint.
            STOP_MIRROR.set(Some(StopMirror { session: session.into(), id: id.into(), facts: None }));
            let _scope = MirrorScope;
            let result = super::queue_pause::park_expired_input(held, queue, params);
            deferred = STOP_MIRROR.take().and_then(|item| item.facts);
            match result {
                Ok(done) => parked = done,
                Err(_) => {
                    note_unreadable(session, "held expiry stop recovery");
                    // An interrupted transfer belongs to the durable queue.
                    // Leave its source for reconciliation, never time it out.
                    if !matches!(queue.ingress_evidence(session, id), Ok((false, None))) {
                        return Ok(false);
                    }
                }
            }
        }
        reservation = Some(active);
        Ok(true)
    });
    if !replacement_visible(&committed) {
        drop(reservation);
        if let Some(facts) = deferred {
            // No rename took place. Update the original held record while we
            // still own its publication, without admitting a second writer.
            edit_reserved(publishing, |file| {
                if let Some(row) = file.inputs.iter_mut().find(|row| *row == held) {
                    row.admission = Some(facts);
                }
            })?;
        }
        return committed.map(drop);
    }
    if !publish_replacement(publishing, updated, committed)? { return Ok(()); }
    if held.held_by == HELD_BY_HOST_BUSY {
        let change = if parked || evidence == ExpiryEvidence::Queued { HeldChange::Finished } else { HeldChange::Expired };
        held_change(&held.management_request_id, change);
    }
    readable_again(session, id);
    if parked {
        super::input_ledger_owner::queue_stop_state(session, id, true);
    } else {
        settle(evidence);
    }
    drop(reservation);
    Ok(())
}

/// Dismissal is already durable. Defer cleanup if an older publication or
/// session operation is active. While publication is reserved no worker can
/// claim this entry. A later hold must pass the durable disposition check.
/// Neither waiting for publication nor replacing the file owns the lane.
pub(super) fn dismiss_held(
    session: &str, id: &str, lane: &super::session_coordination::OperationLane,
) -> anyhow::Result<bool> {
    let publishing = try_begin_publication()?
        .ok_or_else(|| anyhow::anyhow!("held writer busy; durable disposition pending"))?;
    drop(lane.try_lock().map_err(|_| anyhow::anyhow!("session input busy; durable disposition pending"))?);
    if find(session, id)?.is_none() {
        return Ok(false);
    }
    finish_as(session, id, HeldChange::Finished, publishing)?;
    Ok(true)
}

fn finish_as(session: &str, client_user_message_id: &str, change: HeldChange, publishing: Publishing) -> anyhow::Result<()> {
    let removed = edit_reserved(publishing, |file| {
        let mut request = None;
        file.inputs.retain_mut(|held| {
            let remove = held.cutex_session_id == session && held.client_user_message_id == client_user_message_id;
            if remove && held.held_by == HELD_BY_HOST_BUSY {
                request = Some(std::mem::take(&mut held.management_request_id));
            }
            !remove
        });
        request
    })?;
    if let Some(request) = removed {
        held_change(&request, change);
    }
    Ok(())
}

/// Restart: claims of a previous process are re-run (C-010 decides delivery).
pub fn unclaim_all() -> anyhow::Result<()> {
    let _writer = begin_publication()?;
    with_file(|file| {
        for held in &mut Arc::make_mut(file).inputs {
            held.claimed = false;
            held.claimed_at = None;
            held.retry = None;
        }
    })
}

/// A definitely-unsent group is still held after one worker pass. Preserve
/// its original FIFO position/deadline while allowing a later admission pass.
pub fn unclaim(session: &str, id: &str) -> anyhow::Result<()> {
    release_claim(session, id, false)
}

/// Only a definitely-unsent hostBusy outcome enters the shared backoff.
pub fn retry_later(session: &str, id: &str) -> anyhow::Result<()> {
    release_claim(session, id, true)
}

fn release_claim(session: &str, id: &str, defer: bool) -> anyhow::Result<()> {
    let writer = begin_publication()?;
    let deferred = with_file(|file| {
        let mut request = None;
        if let Some(held) = Arc::make_mut(file).inputs.iter_mut().find(|held| {
            held.cutex_session_id == session && held.client_user_message_id == id
        }) {
            if defer && held.claimed {
                held.defer(Instant::now());
                if held.held_by == HELD_BY_HOST_BUSY {
                    request = Some(held.management_request_id.clone());
                }
            }
            held.claimed = false;
            held.claimed_at = None;
        }
        request
    })?;
    drop(writer);
    // A sleeping worker may have an older, later timer. One waiter suffices.
    store().1.notify_one();
    if let Some(request) = deferred {
        held_change(&request, HeldChange::Backoff);
    }
    Ok(())
}

pub fn expired_sessions(now: DateTime<Utc>) -> anyhow::Result<Vec<String>> {
    with_file(|file| {
        let mut seen = std::collections::HashSet::new();
        file.inputs.iter().filter(|input| !input.claimed && input.expired(now))
            .filter_map(|input| seen.insert(input.cutex_session_id.as_str()).then(|| input.cutex_session_id.clone()))
            .collect()
    })
}

/// Remove unclaimed inputs past their deadline while holding their session lane.
pub fn take_expired(now: DateTime<Utc>, session: &str) -> anyhow::Result<Vec<HeldOwnerInput>> {
    let expired = |input: &HeldOwnerInput| input.cutex_session_id == session && !input.claimed && input.expired(now);
    let has_expired = with_file(|file| file.inputs.iter().any(expired))?;
    if !has_expired {
        return Ok(Vec::new());
    }
    let removed = edit_file(|file| {
        let (expired, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut file.inputs)
            .into_iter()
            .partition(expired);
        file.inputs = kept;
        expired
    })?;
    for held in &removed {
        if held.held_by == HELD_BY_HOST_BUSY {
            held_change(&held.management_request_id, HeldChange::Expired);
        }
    }
    Ok(removed)
}

/// Bounded diagnostics. No message data or identifiers are exposed, and
/// reading the diagnostic never waits for the held-store mutex or disk.
pub fn claim_diagnostics() -> Value {
    let Ok(guard) = store().0.try_lock() else { return serde_json::json!({"available": false}) };
    let mut active = 0;
    let mut overdue = 0;
    let mut oldest_ms = None;
    let now = Utc::now();
    if let Some(file) = &guard.file {
        for input in file.inputs.iter().filter(|input| input.claimed) {
            active += 1;
            if let Some(since) = input.claimed_at {
                let age = (now - since).num_milliseconds().max(0) as u64;
                oldest_ms = Some(oldest_ms.map_or(age, |old: u64| old.max(age)));
                overdue += usize::from(age >= CLAIM_BUDGET.as_millis() as u64);
            }
        }
    }
    drop(guard);
    serde_json::json!({
        "available": true,
        "claimed": active,
        "oldestClaimedMs": oldest_ms,
        "claimBudgetMs": CLAIM_BUDGET.as_millis() as u64,
        "overdueClaims": overdue,
    })
}

/// Worker: wait until held input may be waiting (or `timeout`).
pub fn wait_for_work(timeout: Duration) {
    let (lock, wake) = store();
    if let Ok(guard) = lock.lock() {
        let now = Instant::now();
        let delay = guard.file.as_ref().and_then(|file| next_wait(file, now))
            .map_or(timeout, |left| left.min(timeout));
        if !delay.is_zero() {
            // Sleep releases the snapshot mutex. Close the first hold and
            // record the reacquisition separately, even on a poisoned wake.
            let Timed(guard, timer) = guard;
            drop(timer);
            let wait = Wait::start();
            let (guard, _) = wake.wait_timeout(guard, delay)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            drop(wait.guard(guard, SNAPSHOT_LOCK));
        }
    }
}

pub fn any_waiting() -> anyhow::Result<bool> {
    with_file(|file| next_wait(file, Instant::now()) == Some(Duration::ZERO))
}

fn next_wait(file: &HeldFile, now: Instant) -> Option<Duration> {
    waiting_heads(file).map(|head| head.wait_left(now)).min()
}

fn waiting_heads(file: &HeldFile) -> impl Iterator<Item = &HeldOwnerInput> {
    let mut seen = std::collections::HashSet::new();
    // Expiry owns an overdue head. Do not use lane tickets just to discover
    // it cannot be claimed, or skip it and admit its successor out of order.
    let now = Utc::now();
    file.inputs.iter().filter(move |held| {
        seen.insert(held.cutex_session_id.as_str()) && !held.claimed
            && !held.held_since.is_empty() && !held.expired(now)
    })
}

#[cfg(test)]
pub(crate) fn reset_for_test() {
    let _writer = begin_publication().unwrap();
    if let Ok(mut guard) = store().0.lock() {
        guard.file = None;
    }
}

#[cfg(test)]
mod provenance_tests {
    use super::*;
    use crate::config::instance::{self, Selection};

    type Probe = (std::path::PathBuf, std::sync::mpsc::Sender<(&'static str, bool, bool)>);
    static IO_PROBE: Mutex<Option<Probe>> = Mutex::new(None);

    pub(super) fn observe_io(path: &std::path::Path, phase: &'static str) {
        let Some((target, send)) = IO_PROBE.lock().unwrap().clone() else { return };
        if path == target {
            let available = store().0.try_lock().is_ok();
            let writers = WRITER.try_lock().is_ok();
            let _ = send.send((phase, available, writers));
        }
    }

    #[test]
    fn cold_load_and_atomic_commit_leave_both_queue_mutexes_free() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        reset_for_test();
        let (send, recv) = std::sync::mpsc::channel();
        *IO_PROBE.lock().unwrap() = Some((path().unwrap(), send));
        let input = HeldOwnerInput::new("held-io", "m", "first", "t", Value::Null, false, Utc::now());
        let read = find("held-io", "m");
        let commit = hold(input.clone());
        *IO_PROBE.lock().unwrap() = None;
        let observations = recv.try_iter().collect::<Vec<_>>();
        reset_for_test();
        assert_eq!(read.unwrap(), None);
        assert_eq!(commit.unwrap(), input);
        assert_eq!(observations, [("read", true, true), ("write", true, true)]);
    }

    #[test]
    fn durable_dismissal_defers_busy_cleanup_without_blocking_or_losing_the_row() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        reset_for_test();
        let session = "held-dismiss";
        let lane = super::super::user_input::session_input_lock(session).unwrap();
        let first = HeldOwnerInput::new(session, "m", "req", "t", Value::Null, false, Utc::now());
        hold(first.clone()).unwrap();
        let busy = begin_publication().unwrap();
        assert!(dismiss_held(session, "m", &lane).is_err());
        let active = lane.try_lock().unwrap();
        drop(busy);
        assert!(dismiss_held(session, "m", &lane).is_err());
        assert_eq!(find(session, "m").unwrap(), Some(first));
        drop(active);
        assert!(dismiss_held(session, "m", &lane).unwrap());
        reset_for_test();
        assert!(!dismiss_held(session, "m", &lane).unwrap());
        reset_for_test();
    }

    #[test]
    fn stalled_edit_keeps_committed_snapshot_and_serializes_the_next_writer() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        reset_for_test();
        let session = "held-stalled";
        let first = HeldOwnerInput::new(session, "first", "req-1", "t", Value::Null, false, Utc::now());
        let mut second = HeldOwnerInput::new(session, "second", "req-2", "t", Value::Null, false, Utc::now());
        second.owner_authorized = Some(false);
        hold(first.clone()).unwrap();
        let (entered, ready) = std::sync::mpsc::channel();
        let (release, proceed) = std::sync::mpsc::channel();
        let selection = instance::selected().unwrap();
        let write = std::thread::spawn(move || {
            let _selection = instance::scoped_test_selection(selection);
            edit_file(move |file| {
                file.inputs.push(second);
                entered.send(()).unwrap();
                proceed.recv_timeout(Duration::from_secs(5)).unwrap();
            })
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(claim_head(session).unwrap().is_none());
        assert_eq!(claim_diagnostics()["available"], true);
        assert_eq!(held_for(session).unwrap(), [first.clone()]);
        let persisted: HeldFile = serde_json::from_slice(&std::fs::read(path().unwrap()).unwrap()).unwrap();
        assert_eq!(persisted.inputs, [first]);
        let selection = instance::selected().unwrap();
        let next = std::thread::spawn(move || {
            let _selection = instance::scoped_test_selection(selection);
            finish(session, "first")
        });
        release.send(()).unwrap();
        write.join().unwrap().unwrap();
        next.join().unwrap().unwrap();
        let committed = held_for(session).unwrap();
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].client_user_message_id, "second");
        assert!(!committed[0].proven_owner());
        assert_eq!(claim_head(session).unwrap().unwrap().management_request_id, "req-2");
        reset_for_test();
        assert_eq!(held_for(session).unwrap(), committed);
        assert!(!has_claim(session).unwrap());
        reset_for_test();
    }

    include!("receipt_mirror_test_support.rs");

    fn expired_stop_input(session: &str, id: &str, input: Value) -> HeldOwnerInput {
        let held = HeldOwnerInput::new(session, id, &format!("req-{id}"), "thread",
            serde_json::json!({"clientUserMessageId":id, "origin":{"kind":"other","clientId":"test"},
                "strategy":"auto", "input":[input]}), false, Utc::now() - chrono::Duration::seconds(62));
        hold(held).unwrap()
    }

    #[test]
    fn expired_stop_stages_image_headers_and_held_bytes_before_the_lane() {
        isolated_mirror_test("expired_stop_stages_image_headers_and_held_bytes_before_the_lane", || {
            use super::super::{image_dimensions, session_coordination, user_input};
            use crate::config::atomic::test_hook;
            use std::rc::Rc;
            use std::cell::RefCell;
            let session = "expiry-stop-io";
            let queue = user_input::user_input_repository().unwrap();
            let image = crate::config::paths::runtime_dir().unwrap().join("held.gif");
            std::fs::write(&image, b"GIF89a\x02\0\x03\0\0\0\0").unwrap();
            let old = expired_stop_input(session, "image", serde_json::json!({"type":"localImage","path":image}));
            queue.stop_queue(session, None, true).unwrap();
            let lane = session_coordination::session_lane(session).unwrap();
            let ticket = lane.try_lock().unwrap().token();
            assert_eq!(expiry_evidence(session, "image"), ExpiryEvidence::NotSent);
            let reads = Rc::new(RefCell::new(Vec::new()));
            let writes = Rc::new(RefCell::new(Vec::new()));
            image_dimensions::BEFORE_IMAGE_HEADER.with(|hook| {
                let reads = reads.clone();
                let lane = lane.clone();
                hook.replace(Some(Box::new(move |p| {
                    if p == image { reads.borrow_mut().push(lane.snapshot().unwrap().active); }
                })));
            });
            let _probe = test_hook::observe({
                let writes = writes.clone();
                let lane = lane.clone();
                move |stage, path| {
                    if path.file_name().unwrap().to_string_lossy().starts_with(".owner-held-inputs.json.tmp-") {
                        writes.borrow_mut().push((stage, lane.snapshot().unwrap().active));
                    }
                }
            });
            finish_expired_if_current(&old, Utc::now(), ticket, ExpiryEvidence::NotSent,
                |_| panic!("stopped input must not time out")).unwrap();
            image_dimensions::BEFORE_IMAGE_HEADER.with(|hook| { hook.take(); });
            let rows = queue.list(session).unwrap().1;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].client_user_message_id, "image");
            assert_eq!((rows[0].input[0]["width"].clone(), rows[0].input[0]["height"].clone()), (2.into(), 3.into()));
            assert!(queue.pause_state(session).unwrap().is_some());
            reset_for_test();
            assert!(find(session, "image").unwrap().is_none());
            assert_eq!((&*reads.borrow(), &*writes.borrow()), (&vec![None], &vec![
                (test_hook::Stage::Created, None), (test_hook::Stage::Written, None)]));
        });
    }

    #[test]
    fn expired_stop_failed_header_is_not_reopened_during_enqueue() {
        isolated_mirror_test("expired_stop_failed_header_is_not_reopened_during_enqueue", || {
            use super::super::{image_dimensions, session_coordination, user_input};
            let session = "expiry-stop-invalid-image";
            let queue = user_input::user_input_repository().unwrap();
            let image = crate::config::paths::runtime_dir().unwrap().join("unsupported.gif");
            std::fs::write(&image, b"unrecognized format").unwrap();
            let old = expired_stop_input(session, "image", serde_json::json!({"type":"localImage","path":image}));
            queue.stop_queue(session, None, true).unwrap();
            let lane = session_coordination::session_lane(session).unwrap();
            let ticket = lane.try_lock().unwrap().token();
            let reads = std::rc::Rc::new(std::cell::Cell::new(0));
            image_dimensions::BEFORE_IMAGE_HEADER.with(|hook| {
                let reads = reads.clone();
                hook.replace(Some(Box::new(move |p| {
                    if p == image {
                        assert!(lane.snapshot().unwrap().active.is_none());
                        reads.set(reads.get() + 1);
                    }
                })));
            });
            finish_expired_if_current(&old, Utc::now(), ticket, ExpiryEvidence::NotSent,
                |_| panic!("missing display metadata must not reject the input")).unwrap();
            image_dimensions::BEFORE_IMAGE_HEADER.with(|hook| { hook.take(); });
            assert_eq!(reads.get(), 1);
            let rows = queue.list(session).unwrap().1;
            assert_eq!(rows.len(), 1);
            assert!(rows[0].input[0].get("width").is_none());
            assert!(find(session, "image").unwrap().is_none());
        });
    }

    #[test]
    fn expired_stop_lost_ticket_and_changed_delivery_do_not_retire_or_send() {
        isolated_mirror_test("expired_stop_lost_ticket_and_changed_delivery_do_not_retire_or_send", || {
            use super::super::{session_coordination, user_input};
            use crate::config::atomic::test_hook;
            let session = "expiry-stop-ticket";
            let queue = user_input::user_input_repository().unwrap();
            let held = expired_stop_input(session, "old", serde_json::json!({"type":"text","text":"old"}));
            let params = user_input::parse_user_input_submit_params(&held.params).unwrap();
            queue.register_identity(session, &params).unwrap();
            queue.stop_queue(session, None, true).unwrap();
            let lane = session_coordination::session_lane(session).unwrap();
            let ticket = lane.try_lock().unwrap().token();
            let probe = test_hook::observe({
                let lane = lane.clone();
                move |stage, path| {
                    if stage == test_hook::Stage::Written && path.file_name().unwrap().to_string_lossy().starts_with(".owner-held-inputs.json.tmp-") {
                        assert!(lane.snapshot().unwrap().active.is_none());
                        drop(lane.try_lock().unwrap());
                    }
                }
            });
            finish_expired_if_current(&held, Utc::now(), ticket, ExpiryEvidence::NotSent,
                |_| panic!("a newer operation owns the input")).unwrap();
            drop(probe);
            assert_eq!(find(session, "old").unwrap(), Some(held.clone()));
            assert!(queue.list(session).unwrap().1.is_empty());

            let ticket = lane.try_lock().unwrap().token();
            let unknown = user_input::InputDelivery::Unknown { thread_id: "thread".into(), since: Utc::now().to_rfc3339() };
            assert!(queue.set_delivery(session, "old", None, Some(unknown.clone())).unwrap());
            finish_expired_if_current(&held, Utc::now(), ticket, ExpiryEvidence::NotSent,
                |_| panic!("an old absence cannot settle a new claim")).unwrap();
            assert_eq!(find(session, "old").unwrap(), Some(held.clone()));
            let ticket = lane.try_lock().unwrap().token();
            let mut settled = None;
            finish_expired_if_current(&held, Utc::now(), ticket, expiry_evidence(session, "old"),
                |evidence| settled = Some(evidence)).unwrap();
            assert_eq!(settled, Some(ExpiryEvidence::Unknown));
            assert!(find(session, "old").unwrap().is_none());
            assert_eq!(queue.delivery(session, "old").unwrap(), Some(unknown));
            assert!(queue.list(session).unwrap().1.is_empty());
        });
    }

    #[test]
    fn expired_stop_rename_failure_preserves_source_and_queue_until_restart() {
        isolated_mirror_test("expired_stop_rename_failure_preserves_source_and_queue_until_restart", || {
            use super::super::{session_coordination, user_input};
            use crate::config::atomic::test_hook;
            let session = "expiry-stop-failure";
            let queue = user_input::user_input_repository().unwrap();
            let stale = expired_stop_input(session, "first", serde_json::json!({"type":"text","text":"first"}));
            let second = expired_stop_input(session, "second", serde_json::json!({"type":"text","text":"second"}));
            queue.stop_queue(session, None, true).unwrap();
            let lane = session_coordination::session_lane(session).unwrap();
            let ticket = lane.try_lock().unwrap().token();
            let mut removed = false;
            let probe = test_hook::observe(move |stage, file| {
                if !removed && stage == test_hook::Stage::Written && file.file_name().unwrap().to_string_lossy().starts_with(".owner-held-inputs.json.tmp-") {
                    std::fs::remove_file(file).unwrap();
                    removed = true;
                }
            });
            let outcome = finish_expired_if_current(&stale, Utc::now(), ticket, ExpiryEvidence::NotSent,
                |_| panic!("no timeout after enqueue"));
            drop(probe);
            assert!(outcome.is_err());
            assert_eq!(queue.list(session).unwrap().1.len(), 1);
            assert!(lane.snapshot().unwrap().active.is_none());
            reset_for_test();
            let first = find(session, "first").unwrap().expect("held source survived failed replace");
            assert!(first.admission.is_some(), "a failed retirement cannot discard the admission writeback");
            assert_eq!(expiry_evidence(session, "first"), ExpiryEvidence::Queued);
            let ticket = lane.try_lock().unwrap().token();
            finish_expired_if_current(&first, Utc::now(), ticket, ExpiryEvidence::Queued,
                |evidence| assert_eq!(evidence, ExpiryEvidence::Queued)).unwrap();
            let ticket = lane.try_lock().unwrap().token();
            finish_expired_if_current(&second, Utc::now(), ticket, ExpiryEvidence::NotSent,
                |_| panic!("second input timed out")).unwrap();
            reset_for_test();
            assert!(held_for(session).unwrap().is_empty());
            let ids = queue.list(session).unwrap().1.into_iter().map(|row| row.client_user_message_id).collect::<Vec<_>>();
            assert_eq!(ids, ["first", "second"]);
            assert!(queue.pause_state(session).unwrap().is_some());
        });
    }

    #[test]
    fn expired_stop_refuses_revoked_devices_and_interrupt_selections() {
        isolated_mirror_test("expired_stop_refuses_revoked_devices_and_interrupt_selections", || {
            use super::super::{session_coordination, user_input, repository};
            let session = "expiry-stop-auth";
            let queue = user_input::user_input_repository().unwrap();
            let lane = session_coordination::session_lane(session).unwrap();
            for (id, token, interrupt) in [("revoked", Some("revoked-device"), false), ("selection", None, true)] {
                let mut held = HeldOwnerInput::new(session, id, id, "thread", serde_json::json!({
                    "clientUserMessageId":id, "origin":{"kind":"other","clientId":"test"},
                    "strategy":"interrupt","input":[{"type":"text","text":id}]
                }), false, Utc::now() - chrono::Duration::seconds(62));
                held.sender = Some(serde_json::from_value(serde_json::json!({
                    "tokenId":token,"full":true,"interrupt":interrupt
                })).unwrap());
                let held = hold(held).unwrap();
                queue.stop_queue(session, None, true).unwrap();
                let ticket = lane.try_lock().unwrap().token();
                finish_expired_if_current(&held, Utc::now(), ticket, ExpiryEvidence::NotSent,
                    |_| panic!("revocation is not a timeout")).unwrap();
                assert!(find(session, id).unwrap().is_none());
            }
            assert!(queue.list(session).unwrap().1.is_empty());
            let failures = repository::management_v2_repository().unwrap().page(repository::ReplayQuery {
                cutex_session_id: Some(session.into()), ..Default::default()
            }).unwrap().events.into_iter().filter_map(|event| event.cutex)
                .filter(|event| event.method == "cutex/userInput/failed")
                .map(|event| event.params["error"]["code"].clone()).collect::<Vec<_>>();
            assert_eq!(failures, [serde_json::json!("owner_authorization_revoked"), serde_json::json!("owner_stopped")]);
        });
    }

    #[test]
    fn disposal_worker_retries_held_cleanup_after_the_ordinary_queue_is_gone() {
        isolated_mirror_test("disposal_worker_retries_held_cleanup_after_the_ordinary_queue_is_gone", || {
            use super::super::{input_disposal as disposal, user_input};
            let worker = disposal::test_worker_lock();
            let session = "held-disposal";
            let id = "old";
            let params = user_input::UserInputSubmitParams {
                interrupt_send: None,
                client_user_message_id: id.into(),
                origin: user_input::UserInputOrigin {
                    kind: user_input::UserInputOriginKind::Backend,
                    client_id: "c".into(),
                },
                strategy: user_input::UserInputStrategy::Queue,
                input: vec![serde_json::json!({"type": "text", "text": "hi"})],
                expected_turn_id: None,
                join_delegation: None,
            };
            let queue = user_input::user_input_repository().unwrap();
            let old = HeldOwnerInput::new(session, id, "req", "t", Value::Null, false,
                Utc::now() - chrono::Duration::seconds(61));
            hold(old.clone()).unwrap();
            queue.enqueue(session, "t", "req", &params).unwrap();
            let receipt = disposal::request(session, id).unwrap();
            let path = disposal::default_ledger_path().unwrap();
            let read = || disposal::Guard::open(&path, false).unwrap().get(session, id).unwrap().unwrap();
            let busy = begin_publication().unwrap();
            disposal::drain_once().unwrap();
            assert!(queue.list(session).unwrap().1.is_empty());
            assert_eq!(find(session, id).unwrap(), Some(old.clone()));
            assert!(read().applied_at.is_none());
            drop(busy);
            let lane = super::super::session_coordination::session_lane(session).unwrap();
            let ticket = lane.try_lock().unwrap().token();
            finish_expired_if_current(&old, Utc::now(), ticket, ExpiryEvidence::NotSent,
                |_| panic!("expiry stole the last source of a pending withdrawal")).unwrap();
            assert_eq!(find(session, id).unwrap(), Some(old.clone()));
            disposal::ensure_started();
            drop(worker);
            let deadline = Instant::now() + Duration::from_secs(15);
            while read().applied_at.is_none() {
                assert!(Instant::now() < deadline, "background cleanup did not converge");
                std::thread::sleep(Duration::from_millis(25));
            }
            assert_eq!(read().disposition_id, receipt.disposition_id);
            assert!(find(session, id).unwrap().is_none());
            assert!(hold(old).is_err());
            assert!(queue.enqueue(session, "t", "replay", &params).is_err());
        });
    }

    #[test]
    fn stale_expiry_does_not_retire_a_replacement_with_the_same_id() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        reset_for_test();
        let session = "held-replaced";
        let id = "m";
        let old = HeldOwnerInput::new(session, id, "old", "t", Value::Null, false,
            Utc::now() - chrono::Duration::seconds(62));
        let mut replacement = old.clone();
        replacement.management_request_id = "new".to_owned();
        replacement.owner_authorized = Some(false);
        hold(old.clone()).unwrap();
        let lane = super::super::session_coordination::session_lane(session).unwrap();
        let ticket = lane.try_lock().unwrap().token();
        finish(session, id).unwrap();
        hold(replacement.clone()).unwrap();
        finish_expired_if_current(&old, Utc::now(), ticket, ExpiryEvidence::Unknown,
            |_| panic!("stale expiry settled a replacement")).unwrap();
        assert_eq!(find(session, id).unwrap(), Some(replacement));
        reset_for_test();
    }

    #[cfg(unix)]
    #[test]
    fn parent_sync_failure_after_rename_keeps_the_visible_held_snapshot() {
        use crate::config::atomic::test_hook;
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        reset_for_test();
        let session = "held-parent-sync";
        let old = HeldOwnerInput::new(session, "old", "req", "t", Value::Null, false,
            Utc::now() - chrono::Duration::seconds(61));
        let file = path().unwrap();
        test_hook::fail_next_sync(&file);
        let error = hold(old.clone()).unwrap_err();
        assert!(format!("{error:#}").contains("injected parent sync failure"));
        let disk: HeldFile = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        assert_eq!(disk.inputs, [old.clone()]);
        assert_eq!(held_for(session).unwrap(), disk.inputs);

        let lane = super::super::session_coordination::session_lane(session).unwrap();
        let ticket = lane.try_lock().unwrap().token();
        test_hook::fail_next_sync(&file);
        let result = finish_expired_if_current(&old, Utc::now(), ticket, ExpiryEvidence::NotSent,
            |_| panic!("uncertain persistence must not acknowledge expiry"));
        assert!(result.is_err());
        assert!(held_for(session).unwrap().is_empty());
        reset_for_test();
        assert!(held_for(session).unwrap().is_empty());
        reset_for_test();
    }

    #[test]
    fn failed_private_replace_does_not_publish_or_forget_existing_claim() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        reset_for_test();
        let session = "held-failure";
        let make = |id| HeldOwnerInput::new(session, id, id, "t", Value::Null, false, Utc::now());
        let original = hold(make("first")).unwrap();
        assert!(claim_head(session).unwrap().is_some());
        let file = path().unwrap();
        let saved = file.with_extension("saved");
        std::fs::rename(&file, &saved).unwrap();
        std::fs::create_dir(&file).unwrap();
        assert!(hold(make("second")).is_err());
        assert!(has_claim(session).unwrap());
        assert!(find(session, "second").unwrap().is_none());
        std::fs::remove_dir(&file).unwrap();
        std::fs::rename(&saved, &file).unwrap();
        unclaim(session, "first").unwrap();
        let second = hold(make("second")).unwrap();
        reset_for_test();
        assert_eq!(held_for(session).unwrap(), [original, second]);
        reset_for_test();
    }

    #[test]
    fn both_workers_share_one_retry_clock_without_blocking_other_heads() {
        let start = Instant::now();
        let now = Utc::now();
        let input = |session, id| HeldOwnerInput::new(session, id, id, "thread", Value::Null, false, now);
        let mut file = HeldFile { inputs: vec![input("a", "first"), input("a", "second")] };
        let bytes = serde_json::to_vec(&file).unwrap();
        let mut time = start;
        for ms in [50, 100, 200, 400, 800, 800] {
            file.inputs[0].defer(time);
            let delay = Duration::from_millis(ms);
            assert_eq!(next_wait(&file, time), Some(delay));
            assert_eq!(next_wait(&file, time + delay), Some(Duration::ZERO));
            assert_eq!(waiting_heads(&file).count(), 1);
            time += delay;
        }
        assert_eq!(serde_json::to_vec(&file).unwrap(), bytes);
        let restored: HeldFile = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(next_wait(&restored, start), Some(Duration::ZERO));
        file.inputs.push(input("b", "first"));
        assert_eq!(next_wait(&file, start), Some(Duration::ZERO));
        file.inputs[2].claimed = true;
        assert!(next_wait(&file, start).unwrap() > Duration::ZERO);
        file.inputs.remove(0);
        assert_eq!(next_wait(&file, start), Some(Duration::ZERO));
    }

    #[test]
    fn host_busy_only_counts_real_backoff_and_committed_terminal_changes() {
        use crate::management::v2::control_timing::{self, file_log::capture_busy, http};
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        reset_for_test();
        let session = "cutex.held-backoff";
        let now = Utc::now();
        let id = uuid::Uuid::new_v4().to_string();
        let key = control_timing::input_message_key("secret-second-id");
        hold(HeldOwnerInput::new(session, "first", &id, "thread", Value::Null, false, now)).unwrap();
        hold(HeldOwnerInput::new(session, "second", "secret-second-id", "thread", Value::Null, false, now)).unwrap();
        let records = capture_busy(|| {
            let claimed = claim_head(session).unwrap().unwrap();
            unclaim(session, "first").unwrap(); // worker failure is not host contention
            assert!(claim_head(session).unwrap().is_some());
            {
                let _scope = http::worker(&claimed.management_request_id);
                control_timing::admission::Reason::AskReadBusy.count();
                retry_later(session, "first").unwrap();
                retry_later(session, "first").unwrap();
            }
            finish(session, "first").unwrap();
            finish(session, "first").unwrap();
            let later = now + chrono::Duration::seconds(61);
            assert_eq!(take_expired(later, session).unwrap().len(), 1);
            assert!(take_expired(later, session).unwrap().is_empty());
            finish(session, "second").unwrap();
        });
        reset_for_test();
        assert_eq!(records.len(), 3);
        assert_eq!(records[0]["stage"], "heldBackoff");
        assert_eq!(records[0]["requestId"], id);
        assert_eq!(records[0]["lastAdmissionSignal"], "AskReadBusy");
        assert_eq!(records[1]["stage"], "heldTerminal");
        assert_eq!(records[1]["disposition"], "finished");
        assert_eq!(records[1]["requestId"], id);
        assert!(records[1]["lastAdmissionSignal"].is_null());
        assert_eq!(records[2]["stage"], "heldTerminal");
        assert_eq!(records[2]["disposition"], "expired");
        assert_eq!(records[2]["requestId"], key);
        assert!(!serde_json::to_string(&records).unwrap().contains("secret"));
    }

    #[test]
    fn empty_expiry_scan_preserves_queue_file() {
        let _home_lock = crate::config::paths::test_home_env_lock();
        let root = crate::config::paths::home_dir().unwrap().join(format!("oe-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
        let previous = instance::selected().unwrap();
        instance::set_test_selection(Selection::Custom(root.join(".cutex")));
        reset_for_test();

        let now = Utc::now();
        let session = "cutex.held-expiry";
        hold(HeldOwnerInput::new(session, "first", "req-1", "thread-1", serde_json::json!({}), false, now)).unwrap();
        hold(HeldOwnerInput::new(session, "second", "req-2", "thread-1", serde_json::json!({}), false, now)).unwrap();
        let queue_path = path().unwrap();
        let mut original = std::fs::read(&queue_path).unwrap();
        original.extend_from_slice(b"\n \n ");
        std::fs::write(&queue_path, &original).unwrap();

        assert!(take_expired(now, session).unwrap().is_empty());
        assert!(claim_head(session).unwrap().unwrap().claimed);
        assert_eq!(std::fs::read(&queue_path).unwrap(), original);
        let expired = take_expired(now + chrono::Duration::seconds(61), session).unwrap();
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].client_user_message_id, "second");
        assert_eq!(claim_diagnostics()["claimed"], 1);
        let persisted: HeldFile = serde_json::from_slice(&std::fs::read(&queue_path).unwrap()).unwrap();
        assert_eq!(persisted.inputs.len(), 1);
        assert!(!persisted.inputs[0].claimed);

        reset_for_test();
        instance::set_test_selection(previous);
        let _ = std::fs::remove_dir_all(root);
    }

    /// The owner flag is always written; a record without it (r288) reads
    /// back as not proven owner after a cold load.
    #[test]
    fn held_input_provenance_is_written_and_missing_reads_as_not_owner() {
        let _home_lock = crate::config::paths::test_home_env_lock();
        let root = crate::config::paths::home_dir().unwrap().join(format!("oh-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
        let previous = instance::selected().unwrap();
        instance::set_test_selection(Selection::Custom(root.join(".cutex")));
        reset_for_test();
        let now = Utc::now();
        crate::management::users::set_current_principal(None);
        let owner = HeldOwnerInput::new("cutex.held-prov", "owner-1", "req-1", "thread-1", serde_json::json!({}), false, now);
        crate::management::users::set_current_principal(Some(crate::management::users::Principal::User {
            id: "user-1".into(), name: "Shared".into(), grant: Default::default() }));
        let shared = HeldOwnerInput::new("cutex.held-prov", "shared-1", "req-2", "thread-1", serde_json::json!({}), false, now);
        crate::management::users::set_current_principal(None);
        assert_eq!((owner.owner_authorized, shared.owner_authorized), (Some(true), Some(false)));
        hold(owner).unwrap();
        hold(shared).unwrap();
        // Round trip: both flags are on disk, and a cold load reads them back.
        let raw: Value = serde_json::from_slice(&std::fs::read(path().unwrap()).unwrap()).unwrap();
        let flags: Vec<Value> = raw["inputs"].as_array().unwrap().iter().map(|input| input["ownerAuthorized"].clone()).collect();
        assert_eq!(flags, [Value::Bool(true), Value::Bool(false)], "{raw}");
        reset_for_test();
        let loaded = held_for("cutex.held-prov").unwrap();
        assert_eq!(loaded.iter().map(HeldOwnerInput::proven_owner).collect::<Vec<_>>(), [true, false]);
        // A legacy record (no field) cold-loads as not proven owner.
        let mut legacy = raw.clone();
        for input in legacy["inputs"].as_array_mut().unwrap() { input.as_object_mut().unwrap().remove("ownerAuthorized"); }
        std::fs::write(path().unwrap(), serde_json::to_vec(&legacy).unwrap()).unwrap();
        reset_for_test();
        let loaded = held_for("cutex.held-prov").unwrap();
        assert_eq!(loaded.len(), 2);
        assert!(loaded.iter().all(|held| held.owner_authorized.is_none() && !held.proven_owner()));
        reset_for_test();
        instance::set_test_selection(previous);
        let _ = std::fs::remove_dir_all(&root);
    }
}

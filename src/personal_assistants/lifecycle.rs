//! Durable archive and restore of a Personal Assistant. The registry gate and
//! the intent commit together. External effects run without a PA write lock.
use super::{bounded, fault, require, Assistant, DirectorRequest, RequestState, Store};
use crate::agent_bus::alarms::Alarm;
use crate::schedules::{Schedule, UpdateArgs};
use crate::session::model::CutexSessionRecord;
use anyhow::{Context, Result};
use chrono::{DateTime, Local, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::path::Path;

pub(super) const REQUEST_HOLD: &str = "Paused while the Personal Assistant is archived.";
const ALARM_PAUSED: &str = "pausedPersonalAssistant";

fn validate_id(id: &str) -> Result<()> {
    require(
        id.strip_prefix("pa-")
            .is_some_and(|key| key.len() == 32 && key.bytes().all(|byte| byte.is_ascii_hexdigit())),
        "assistant_not_found",
    )
}

// Additive within the r300 schema version. Old readers see a disabled assistant
// and use the existing archived session/project and disabled schedule formats.
pub fn install_schema(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS pa_lifecycle (
        assistant TEXT PRIMARY KEY REFERENCES pa_assistants(id),
        body TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS pa_lifecycle_actions (
        action TEXT PRIMARY KEY,
        assistant TEXT NOT NULL REFERENCES pa_assistants(id),
        request TEXT NOT NULL,
        receipt TEXT
    );",
    )?;
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum State {
    #[default]
    Active,
    Archiving,
    Archived,
    Restoring,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Operation {
    Archive,
    Restore,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Request {
    pub action_id: String,
    pub expected_revision: u64,
    pub operation: Operation,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Receipt {
    pub assistant_id: String,
    pub session_id: String,
    pub action_id: String,
    pub state: State,
    pub revision: u64,
    /// The default preference belongs to the desktop instance. Clear it only
    /// if it still points to this host and assistant.
    pub default_invalidation_reason: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct HeldRequest {
    id: String,
    revision: u64,
    detail: Option<String>,
    director_index: Option<String>,
    revision_was_current: bool,
}

#[derive(Serialize, Deserialize)]
struct Journal {
    state: State,
    request: Request,
    session: String,
    project: String,
    was_enabled: bool,
    gated_revision: u64,
    schedules: Option<Vec<Schedule>>,
    held_requests: Vec<HeldRequest>,
}

/// Each effect must verify its durable target identity and make repeating the
/// exact step harmless. Session effects use reversible archive, never delete.
/// Neither restore nor repair should implicitly start the assistant runtime.
pub trait Effects {
    fn schedules(&mut self, session: &str) -> Result<Vec<Schedule>>;
    fn apply(&mut self, effect: Effect<'_>) -> Result<()>;
    fn changed(&mut self, _state: State, _receipt: Option<&Receipt>) {}
}

pub enum Effect<'a> {
    Session {
        session: &'a str,
        archived: bool,
        action_id: &'a str,
    },
    Project {
        project: &'a str,
        session: &'a str,
        archived: bool,
        action_id: &'a str,
    },
    Schedule {
        original: &'a Schedule,
        enabled: bool,
        action_id: &'a str,
    },
    Alarms {
        session: &'a str,
        paused: bool,
    },
}

fn read(conn: &Connection, id: &str) -> Result<Option<Journal>> {
    let exists = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='pa_lifecycle' AND type='table')",
        [],
        |row| row.get::<_, bool>(0),
    )?;
    if !exists {
        return Ok(None);
    }
    let body: Option<String> = conn
        .query_row(
            "SELECT body FROM pa_lifecycle WHERE assistant=?1",
            [id],
            |row| row.get(0),
        )
        .optional()?;
    body.map(|json| serde_json::from_str(&json).map_err(Into::into))
        .transpose()
}

fn save(conn: &Connection, id: &str, journal: &Journal) -> Result<()> {
    conn.execute(
        "INSERT INTO pa_lifecycle(assistant,body) VALUES(?1,?2)
        ON CONFLICT(assistant) DO UPDATE SET body=excluded.body",
        params![id, serde_json::to_string(journal)?],
    )?;
    Ok(())
}

pub fn status(store: &Store, id: &str) -> Result<State> {
    status_in(&store.connection()?,id)
}

pub(super) fn has_action(store:&Store,action:&str)->Result<bool> {
    let db=store.connection()?;
    let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pa_lifecycle_actions')",[],|r|r.get(0))?;
    if !exists {return Ok(false);}
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM pa_lifecycle_actions WHERE action=?1)",[action],|r|r.get(0))?)
}

pub(super) fn status_in(conn:&Connection,id:&str)->Result<State> {
    Ok(read(conn,id)?.map_or(State::Active,|entry|entry.state))
}

pub fn ensure_configurable(conn: &Connection, id: &str) -> Result<()> {
    let state = read(conn, id)?.map_or(State::Active, |entry| entry.state);
    require(state == State::Active, "assistant_lifecycle_locked")
}

/// Sessions created for a PA remain protected even if its registry is missing.
/// Propagate unexpected registry read errors to the delete fence.
pub fn protects_session(id: &str, record: Option<&CutexSessionRecord>) -> Result<bool> {
    protects_session_with_timeout(id, record, std::time::Duration::ZERO)
}

/// Deletion can spend a small, bounded budget on a concurrent SQLite writer.
/// Other authority checks keep their zero-wait behavior.
pub fn protects_session_for_delete(id: &str, record: &CutexSessionRecord) -> Result<bool> {
    protects_session_with_timeout(id, Some(record), std::time::Duration::from_millis(250))
}

fn protects_session_with_timeout(id: &str, record: Option<&CutexSessionRecord>, timeout: std::time::Duration) -> Result<bool> {
    if record.is_some_and(super::host::dedicated_session) {
        return Ok(true);
    }
    let root = Store::default_root()?;
    bound_in_root(&root, id, timeout)
}

/// One scheduler pass resolves its registry root once. A new binding or a
/// first registry created between two targets must be seen on the next read.
#[derive(Default)]
pub(crate) struct ProtectionScan(std::cell::OnceCell<std::path::PathBuf>);

impl ProtectionScan {
    pub(crate) fn protects(&self, id: &str, row: &CutexSessionRecord) -> Result<bool> {
        if super::host::dedicated_session(row) { return Ok(true); }
        if self.0.get().is_none() {
            let _ = self.0.set(Store::default_root()?);
        }
        bound_in_root(self.0.get().expect("registry root resolved"), id, std::time::Duration::ZERO)
    }
}

fn bound_in_root(root: &Path, id: &str, timeout: std::time::Duration) -> Result<bool> {
    if !root.join(super::store::DB).try_exists()? {
        return Ok(false);
    }
    is_bound(&Store::read_only_with_timeout(root, timeout)?, id)
}

#[test]
fn protection_scan_observes_first_registry_and_subsequent_unbind() {
    let root = std::env::temp_dir().join(format!("pa-scan-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let id = "cutex.00000000-0000-0000-0000-0000000000b1";
    let record = CutexSessionRecord::new(
        id.into(), Some("thread".into()), "mock".into(), "/tmp".into(), None,
    ).unwrap();
    let scan = ProtectionScan(std::cell::OnceCell::from(root.clone()));
    assert!(!scan.protects(id, &record).unwrap());
    let db = Connection::open(root.join(super::store::DB)).unwrap();
    db.execute("CREATE TABLE pa_assistants(session TEXT)", []).unwrap();
    db.execute("INSERT INTO pa_assistants(session) VALUES(?1)", [id]).unwrap();
    assert!(scan.protects(id, &record).unwrap());
    db.execute("DELETE FROM pa_assistants", []).unwrap();
    assert!(!scan.protects(id, &record).unwrap());
    db.execute("DROP TABLE pa_assistants", []).unwrap();
    assert!(scan.protects(id, &record).is_err());
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

fn is_bound(conn: &Connection, id: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pa_assistants WHERE session=?1)",
        [id],
        |row| row.get(0),
    )?)
}

/// Called while the alarm file is locked. During the interval before the
/// alarm-file effect, the existing disabled-assistant rule would cancel alarms.
pub fn holds_alarm(alarm: &Alarm) -> Result<bool> {
    Ok(alarm_disposition(alarm)? == Some(AlarmDisposition::Hold))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AlarmDisposition {
    Allow,
    Hold,
    Obsolete,
}

/// Use under the existing alarm lock. One PA snapshot must decide both
/// lifecycle and obsolete eligibility, since the gate can commit between
/// two independent reads and an obsolete alarm is permanently cancelled.
pub fn alarm_disposition(alarm: &Alarm) -> Result<Option<AlarmDisposition>> {
    if !owned_alarm(alarm, &alarm.to) {
        return Ok(None);
    }
    let root = Store::default_root()?;
    if !root.join(super::store::DB).try_exists()? {
        return Ok(None);
    }
    alarm_disposition_at(&mut Store::read_only(&root)?, alarm)
}

fn alarm_disposition_at(conn: &mut Connection, alarm: &Alarm) -> Result<Option<AlarmDisposition>> {
    let tx = conn.transaction()?;
    let body: Option<String> = tx
        .query_row(
            "SELECT body FROM pa_assistants WHERE session=?1",
            [&alarm.to],
            |row| row.get(0),
        )
        .optional()?;
    let Some(body) = body else { return Ok(None) };
    let row: Assistant = serde_json::from_str(&body)?;
    if read(&tx, &row.id)?.is_some() {
        return Ok(Some(AlarmDisposition::Hold));
    }
    let eligible = row.enabled
        && (alarm.owner != super::phase1::BRIEF_OWNER
            || row.brief.is_some_and(|brief| {
                !brief.times.is_empty() && brief.pending.is_some_and(|run| run.id == alarm.alarm_id)
            }));
    Ok(Some(if eligible {
        AlarmDisposition::Allow
    } else {
        AlarmDisposition::Obsolete
    }))
}

/// Scheduler admission fence for ordinary schedules and PA templates. Hold
/// through every intermediate state, including the restored session's first
/// availability before the final registry commit.
pub fn holds_session(session: &str) -> Result<bool> {
    holds_session_with_timeout(session, std::time::Duration::ZERO)
}

/// Wait for the lifecycle store before acquiring runtime locks. The final
/// authority check decides the hold with `holds_session` and no busy wait.
pub fn preflight_runtime_start(session: &str) -> Result<()> {
    if crate::management::v2::session_coordination::thread_holds_lane()
        || crate::agent_management::host_fence_registered()
    {
        return Ok(());
    }
    holds_session_for_runtime_start(session).map(drop)
}

pub(crate) fn holds_session_for_runtime_start(session: &str) -> Result<bool> {
    let timeout = if crate::management::v2::session_coordination::thread_holds_lane()
        || crate::agent_management::host_fence_registered()
    {
        std::time::Duration::ZERO
    } else {
        crate::store::sqlite_contention::RUNTIME_BUSY_TIMEOUT
    };
    holds_session_with_timeout(session, timeout)
}

const RUNTIME_READ_STORE: &str = "personal_assistants";
const RUNTIME_READ_PHASE: &str = "read_runtime_lifecycle";

#[derive(Debug)]
struct RegistryNotReady;

impl std::fmt::Display for RegistryNotReady {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Personal Assistant registry is not initialized yet. Retry the operation.")
    }
}

impl std::error::Error for RegistryNotReady {}

pub(crate) fn is_runtime_read_busy(error: &anyhow::Error) -> bool {
    error.is::<RegistryNotReady>()
        || crate::store::sqlite_contention::is_busy_at(error, RUNTIME_READ_STORE, RUNTIME_READ_PHASE)
}

/// A stock start encountered PA contention after acquiring a durable claim.
/// The claim or the prior offline intent could not be safely restored.
#[derive(Debug)]
pub(crate) struct RuntimeReadBusyUnsettled(pub String);

impl std::fmt::Display for RuntimeReadBusyUnsettled {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for RuntimeReadBusyUnsettled {}

pub(crate) fn is_retryable_runtime_read_busy(error: &anyhow::Error) -> bool {
    is_runtime_read_busy(error) && !error.is::<RuntimeReadBusyUnsettled>()
}

fn holds_session_with_timeout(session: &str, timeout: std::time::Duration) -> Result<bool> {
    let root = Store::default_root()?;
    if !root.join(super::store::DB).try_exists()? {
        return Ok(false);
    }
    crate::store::sqlite_contention::context((|| {
        let conn = Store::read_only_with_timeout(&root, timeout)?;
        let assistant: Option<String> = conn
            .query_row("SELECT id FROM pa_assistants WHERE session=?1", [session], |row| row.get(0))
            .optional()
            .map_err(|error| {
                // A first opener publishes the file before committing the base schema.
                // Never migrate, sleep, or infer an unbound session under a writer lock.
                // A missing table in a versioned database remains a hard failure.
                if error.sqlite_error_code() == Some(rusqlite::ErrorCode::Unknown)
                    && matches!(conn.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0)), Ok(0))
                    && matches!(conn.table_exists(None, "pa_assistants"), Ok(false))
                {
                    anyhow::Error::new(error).context(RegistryNotReady)
                } else {
                    anyhow::Error::new(error)
                }
            })?;
        let Some(id) = assistant else { return Ok(false) };
        Ok(read(&conn, &id)?.is_some())
    })(), RUNTIME_READ_STORE, RUNTIME_READ_PHASE, "autocommit", timeout.as_millis())
}

fn owned_alarm(alarm: &Alarm, session: &str) -> bool {
    alarm.to == session && (alarm.owner == session || alarm.owner == super::phase1::BRIEF_OWNER)
}

/// Apply under the existing alarm store lock. Preserve schedule time, payload,
/// and send identity. Queued or explicitly cancelled alarms stay as they are.
pub fn apply_alarms(alarms: &mut [Alarm], session: &str, paused: bool) {
    let (before, after) = if paused {
        ("scheduled", ALARM_PAUSED)
    } else {
        (ALARM_PAUSED, "scheduled")
    };
    for alarm in alarms
        .iter_mut()
        .filter(|alarm| owned_alarm(alarm, session) && alarm.state == before)
    {
        alarm.state = after.into();
    }
}

/// List only enabled schedules. A schedule already disabled by the owner must
/// remain disabled when the assistant is restored.
pub fn collect_schedules(store: &crate::schedules::Store, session: &str) -> Result<Vec<Schedule>> {
    let mut cursor = None;
    let mut schedules = Vec::new();
    loop {
        let page = store.list(Some(session), cursor.as_deref(), 100)?;
        schedules.extend(page.data.into_iter().filter(|schedule| schedule.enabled));
        let Some(next) = page.next_cursor else {
            return Ok(schedules);
        };
        cursor = Some(next);
    }
}

/// The original schedule is frozen in the journal before the first mutation.
/// Exact action replay and schedule revision checks guard each external write.
pub fn apply_schedule(
    store: &crate::schedules::Store,
    original: &Schedule,
    enabled: bool,
    action_id: &str,
    now: DateTime<Utc>,
) -> Result<()> {
    let expected_revision = original
        .revision
        .checked_add(u64::from(enabled))
        .context("schedule revision overflow")?;
    if enabled {
        let current = match store.get(&original.id) {
            Ok(current) => current,
            Err(error)
                if matches!(
                    error.downcast_ref::<crate::schedules::Error>(),
                    Some(crate::schedules::Error::NotFound)
                ) =>
            {
                return Ok(())
            }
            Err(error) => return Err(error),
        };
        // An older owner can change schedules while the journal is archived.
        // Resume only the exact pause the archive made. This also skips a
        // schedule already resumed by an interrupted run of this action.
        if current.revision != expected_revision
            || current.enabled
            || current.target_session_id != original.target_session_id
            || current.rule != original.rule
            || current.message != original.message
            || current.timezone != original.timezone
            || current.created_at != original.created_at
            || current.assistant_template != original.assistant_template
        {
            return Ok(());
        }
    }
    store.update_linked(
        &original.id,
        UpdateArgs {
            action_id: action_id.into(),
            expected_revision,
            target_session_id: original.target_session_id.clone(),
            message: original.message.clone(),
            rule: original.rule.clone(),
            enabled,
        },
        original.assistant_template.clone(),
        now,
        &Local,
        |_| Ok(()),
    )?;
    Ok(())
}

fn pause_requests(
    tx: &Transaction<'_>,
    assistant: &Assistant,
    held: &mut Vec<HeldRequest>,
) -> Result<()> {
    let mut query = tx.prepare(
        "SELECT body,director FROM pa_requests
        WHERE assistant=?1 AND state IN ('awaitingOwner','queued','clarification') ORDER BY seq",
    )?;
    let rows = query
        .query_map([&assistant.id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (body, director_index) in rows {
        let mut request: DirectorRequest = serde_json::from_str(&body)?;
        let existing = held.iter().position(|previous| previous.id == request.id);
        let continuing = existing
            .map(|index| &held[index])
            .filter(|_| request.detail.as_deref() == Some(REQUEST_HOLD));
        if continuing.is_some_and(|previous| previous.revision == request.revision) {
            continue;
        }
        request.revision = request
            .revision
            .checked_add(1)
            .context("request revision overflow")?;
        // An older reader can advance the request revision while carrying
        // the pause text forward. Keep the original detail without treating
        // that revision change as a new confirmation.
        let (detail, director_index, revision_was_current) = match continuing {
            Some(previous) => (
                previous.detail.clone(),
                director_index.or_else(|| {
                    previous
                        .director_index
                        .clone()
                        .filter(|director| Some(director) == request.director.session_id.as_ref())
                }),
                false,
            ),
            None => (
                request.detail.take(),
                director_index,
                assistant.request_revision_current(&request),
            ),
        };
        request.detail = Some(REQUEST_HOLD.into());
        super::request_staleness::clear(&mut request);
        let snapshot = HeldRequest {
            id: request.id.clone(),
            revision: request.revision,
            detail,
            director_index,
            revision_was_current,
        };
        tx.execute(
            "UPDATE pa_requests SET director=NULL, body=?1 WHERE id=?2",
            params![serde_json::to_string(&request)?, request.id],
        )?;
        if let Some(index) = existing {
            held[index] = snapshot;
        } else {
            held.push(snapshot);
        }
    }
    Ok(())
}

fn resume_requests(
    tx: &Transaction<'_>,
    assistant: &Assistant,
    held: Vec<HeldRequest>,
) -> Result<()> {
    for previous in held {
        let body: Option<String> = tx
            .query_row(
                "SELECT body FROM pa_requests WHERE id=?1 AND assistant=?2",
                params![previous.id, assistant.id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(body) = body else { continue };
        let mut request: DirectorRequest = serde_json::from_str(&body)?;
        if request.revision != previous.revision || request.detail.as_deref() != Some(REQUEST_HOLD)
        {
            continue; // Preserve an owner's cancellation during the hold.
        }
        request.revision = request
            .revision
            .checked_add(1)
            .context("request revision overflow")?;
        request.detail = previous.detail;
        super::request_staleness::clear(&mut request);
        if previous.revision_was_current
            && assistant.enabled
            && assistant.config.project_ids.contains(&request.project_id)
        {
            // Admission still requires the same authenticated Director seat.
            request.assistant_revision = assistant.revision;
        }
        tx.execute(
            "UPDATE pa_requests SET director=?1, body=json_set(?2,'$.followupResumedAt',?4) WHERE id=?3",
            params![
                previous.director_index,
                serde_json::to_string(&request)?,
                request.id,
                Utc::now().to_rfc3339()
            ],
        )?;
    }
    Ok(())
}

pub(crate) fn step_id(id: &str, request: &Request, step: &str) -> String {
    format!(
        "pa-lifecycle-{}",
        crate::approvals::request_digest(&json!([id, request, step]))
    )
}

fn verify_binding(row: &Assistant, journal: &Journal) -> Result<()> {
    require(
        row.session_id.as_deref() == Some(journal.session.as_str())
            && row.coordination_project_id == journal.project,
        "assistant_lifecycle_conflict",
    )
}

fn verify_gate(row: &Assistant, journal: &Journal) -> Result<()> {
    verify_binding(row, journal)?;
    require(
        !row.enabled && row.revision == journal.gated_revision,
        "assistant_lifecycle_conflict",
    )
}

pub(super) fn verify_self_archive_in(db:&Connection,row:&Assistant,action:&str,expected:u64)->Result<Request> {
    let journal=read(db,&row.id)?.ok_or_else(||fault("assistant_lifecycle_conflict"))?;
    verify_gate(row,&journal)?;
    require(journal.request.action_id==action && journal.request.expected_revision==expected
        && journal.request.operation==Operation::Archive && journal.gated_revision==expected.checked_add(1).ok_or_else(||fault("revision_conflict"))?
        && matches!(journal.state,State::Archiving|State::Archived),"assistant_lifecycle_conflict")?;
    Ok(journal.request)
}

/// A real owner settlement may adopt the current disabled registry revision;
/// the original lifecycle request and paused-work snapshots remain frozen.
pub(super) fn rebase_owner_settlement_in(tx:&Transaction<'_>,row:&Assistant,request:&Request)->Result<()> {
    require(super::self_settlement::claimed_core_in(tx,&row.id,&request.action_id)?,"self_action_owner_settlement_required")?;
    let mut journal=read(tx,&row.id)?.ok_or_else(||fault("assistant_lifecycle_conflict"))?;
    require(journal.request==*request && request.operation==Operation::Archive,"assistant_lifecycle_conflict")?;
    verify_binding(row,&journal)?;
    if journal.state==State::Archived {return Ok(());}
    require(journal.state==State::Archiving && !row.enabled && row.revision>=journal.gated_revision,"assistant_lifecycle_conflict")?;
    if row.revision!=journal.gated_revision {
        journal.gated_revision=row.revision;
        for held in &mut journal.held_requests {held.revision_was_current=false;}
        save(tx,&row.id,&journal)?;
    }
    Ok(())
}

/// A failed effect leaves an on-disk operation with the same action ID and
/// the PA disabled. Retry by original Request or recover it through pending().
pub fn run(
    store: &Store,
    id: &str,
    request: &Request,
    effects: &mut impl Effects,
) -> Result<Receipt> {
    validate_id(id)?;
    bounded(&request.action_id, 160)?;
    let _lifecycle_guard = store.provisioning_lock(id)?;
    let mut conn = store.connection()?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let previous: Option<(String, String, Option<String>)> = tx
        .query_row(
            "SELECT assistant,request,receipt FROM pa_lifecycle_actions WHERE action=?1",
            [&request.action_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let opening = previous.is_none();
    let mut journal = if let Some((assistant, original, receipt)) = previous {
        require(
            assistant == id && serde_json::from_str::<Request>(&original)? == *request,
            "action_conflict",
        )?;
        if let Some(receipt) = receipt {
            return Ok(serde_json::from_str(&receipt)?);
        }
        let pending = read(&tx, id)?.context("assistant lifecycle intent missing")?;
        require(pending.request == *request, "assistant_lifecycle_locked")?;
        verify_gate(&Store::read(&tx, id)?, &pending)?;
        pending
    } else {
        let mut assistant = Store::read(&tx, id)?;
        require(
            assistant.revision == request.expected_revision,
            "revision_conflict",
        )?;
        require(
            assistant.runtime_transition.is_none(),
            "assistant_runtime_migration_pending",
        )?;
        require(
            super::naming::pending(&tx, id)?.is_none(),
            "assistant_rename_pending",
        )?;
        let session = assistant
            .session_id
            .clone()
            .ok_or_else(|| fault("creation_binding_incomplete"))?;
        require(
            assistant.coordination_project_id == format!("{id}-home"),
            "binding_conflict",
        )?;
        let prior = read(&tx, id)?;
        let journal = match (request.operation, prior) {
            (Operation::Archive, None) => {
                let mut held_requests = Vec::new();
                pause_requests(&tx, &assistant, &mut held_requests)?;
                let was_enabled = assistant.enabled;
                assistant.enabled = false;
                assistant.revision = assistant
                    .revision
                    .checked_add(1)
                    .context("assistant revision overflow")?;
                Store::save(&tx, &assistant)?;
                Journal {
                    state: State::Archiving,
                    request: request.clone(),
                    session,
                    project: assistant.coordination_project_id,
                    was_enabled,
                    gated_revision: assistant.revision,
                    schedules: None,
                    held_requests,
                }
            }
            (Operation::Restore, Some(mut archived)) if archived.state == State::Archived => {
                verify_binding(&assistant, &archived)?;
                require(
                    assistant.revision >= archived.gated_revision,
                    "assistant_lifecycle_conflict",
                )?;
                if assistant.enabled || assistant.revision != archived.gated_revision {
                    // A stopped rollback left the archive journal intact, but
                    // its reader could write newer registry choices.
                    archived.was_enabled = assistant.enabled;
                    for request in &mut archived.held_requests {
                        request.revision_was_current = false;
                    }
                    pause_requests(&tx, &assistant, &mut archived.held_requests)?;
                    assistant.enabled = false;
                    assistant.revision = assistant
                        .revision
                        .checked_add(1)
                        .context("assistant revision overflow")?;
                    Store::save(&tx, &assistant)?;
                    archived.gated_revision = assistant.revision;
                }
                archived.state = State::Restoring;
                archived.request = request.clone();
                archived
            }
            _ => return Err(fault("assistant_lifecycle_locked")),
        };
        tx.execute(
            "INSERT INTO pa_lifecycle_actions(action,assistant,request) VALUES(?1,?2,?3)",
            params![request.action_id, id, serde_json::to_string(request)?],
        )?;
        save(&tx, id, &journal)?;
        journal
    };
    tx.commit()?;
    if opening {
        effects.changed(journal.state, None);
    }

    let archived = request.operation == Operation::Archive;
    if journal.schedules.is_none() {
        require(archived, "assistant_lifecycle_conflict")?;
        let schedules = effects.schedules(&journal.session)?;
        require(
            schedules
                .iter()
                .all(|schedule| schedule.enabled && schedule.target_session_id == journal.session),
            "assistant_lifecycle_conflict",
        )?;
        journal.schedules = Some(schedules);
        save(&conn, id, &journal)?;
    }
    let session = &journal.session;
    let project = &journal.project;
    let session_id = step_id(id, request, "session");
    let project_id = step_id(id, request, "project");
    if archived {
        effects.apply(Effect::Alarms {
            session,
            paused: true,
        })?;
    } else {
        effects.apply(Effect::Project {
            project,
            session,
            archived,
            action_id: &project_id,
        })?;
        effects.apply(Effect::Session {
            session,
            archived,
            action_id: &session_id,
        })?;
    }
    for original in journal
        .schedules
        .as_deref()
        .context("assistant schedules missing")?
    {
        effects.apply(Effect::Schedule {
            original,
            enabled: !archived,
            action_id: &step_id(id, request, &original.id),
        })?;
    }
    if archived {
        effects.apply(Effect::Session {
            session,
            archived,
            action_id: &session_id,
        })?;
        effects.apply(Effect::Project {
            project,
            session,
            archived,
            action_id: &project_id,
        })?;
    } else {
        effects.apply(Effect::Alarms {
            session,
            paused: false,
        })?;
    }

    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut row = Store::read(&tx, id)?;
    verify_gate(&row, &journal)?;
    let state = if archived {
        journal.state = State::Archived;
        save(&tx, id, &journal)?;
        State::Archived
    } else {
        row.enabled = journal.was_enabled;
        row.revision = row
            .revision
            .checked_add(1)
            .context("assistant revision overflow")?;
        resume_requests(&tx, &row, journal.held_requests)?;
        Store::save(&tx, &row)?;
        tx.execute("DELETE FROM pa_lifecycle WHERE assistant=?1", [id])?;
        State::Active
    };
    let receipt = Receipt {
        assistant_id: id.into(),
        session_id: journal.session,
        action_id: request.action_id.clone(),
        state,
        revision: row.revision,
        default_invalidation_reason: archived.then(|| "assistantArchived".into()),
    };
    tx.execute(
        "UPDATE pa_lifecycle_actions SET receipt=?1 WHERE action=?2",
        params![serde_json::to_string(&receipt)?, request.action_id],
    )?;
    let actor=if super::self_settlement::claimed_core_in(&tx,id,&request.action_id)? {"owner".into()} else {super::self_actions::core_intent_in(&tx,id,&request.action_id)?.map(|intent|intent.target().actor_session().to_owned()).unwrap_or_else(||"owner".into())};
    tx.execute("INSERT INTO pa_audit(assistant,actor,action,verb,at,detail) VALUES(?1,?2,?3,?4,?5,?6)",
        params![id, actor, request.action_id, if archived { "archive" } else { "restore" },
            crate::management::instance::now_utc(), serde_json::to_string(&receipt)?])?;
    trim_receipts(&tx)?;
    tx.commit()?;
    effects.changed(state, Some(&receipt));
    Ok(receipt)
}

fn trim_receipts(conn: &Connection) -> Result<()> {
    conn.execute(
        "DELETE FROM pa_lifecycle_actions WHERE rowid IN (
            SELECT a.rowid FROM pa_lifecycle_actions a
            WHERE a.receipt IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM pa_lifecycle j
                WHERE j.assistant=a.assistant
                    AND json_extract(j.body,'$.request.actionId')=a.action
            )
            ORDER BY a.rowid
            LIMIT max(0,(SELECT count(*) FROM pa_lifecycle_actions WHERE receipt IS NOT NULL)-512)
        )",
        [],
    )?;
    Ok(())
}

fn pending_at(conn: &Connection) -> Result<Vec<(String, Request)>> {
    let exists = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='pa_lifecycle')",
        [],
        |row| row.get::<_, bool>(0),
    )?;
    if !exists {
        return Ok(Vec::new());
    }
    let mut query = conn.prepare(
        "SELECT assistant,json_extract(body,'$.request') FROM pa_lifecycle
        WHERE json_extract(body,'$.state') IN ('archiving','restoring') ORDER BY assistant",
    )?;
    let rows = query.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    rows.map(|row| {
        let (id, body) = row?;
        Ok((id, serde_json::from_str(&body)?))
    })
    .collect()
}

pub fn pending(store: &Store) -> Result<Vec<(String, Request)>> {
    pending_at(&store.connection()?)
}

/// A completed archive retains only r300-readable business state. A transition
/// requires r301 to finish its external steps before old code can run safely.
pub fn preflight_rollback(home: &Path) -> Result<()> {
    let root = home.join("runtime/personal-assistants");
    if root.join(super::store::DB).try_exists()? {
        require(
            pending_at(&Store::read_only(&root)?)?.is_empty(),
            "assistant_lifecycle_pending_rollback",
        )?;
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BindingRepair {
    Intact,
    AwaitingProvision,
    Rebound(String),
    Missing(String),
}

/// Repair a dangling reference only from the exact creation correlation and
/// coordination membership. Preserve the old identity when no successor can
/// be proved; the owner can recover the original session from its archive.
pub fn repair_binding(store: &Store, id: &str) -> Result<BindingRepair> {
    validate_id(id)?;
    let _guard = store.provisioning_lock(id)?;
    let initial = store.get(id)?;
    let Some(previous) = initial.session_id.as_deref() else {
        return Ok(BindingRepair::AwaitingProvision);
    };
    if crate::session::store::shared_session_row(previous)?.is_some() {
        return Ok(BindingRepair::Intact);
    }
    if status(store, id)? != State::Active {
        return Ok(BindingRepair::Missing(previous.into()));
    }
    let active = crate::session::store::session_catalog(false)?;
    let archived = crate::session::store::session_catalog(true)?;
    let action = format!("human-agent:personal-assistant-{id}");
    let candidate = crate::session::creation_identity::bound_record(
        active.sessions.values().chain(archived.sessions.values()),
        &action,
    )?;
    super::host::with_directory(|directory| {
        let mut conn = store.connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure_configurable(&tx, id)?;
        let mut row = Store::read(&tx, id)?;
        require(
            row.revision == initial.revision && row.session_id == initial.session_id,
            "revision_conflict",
        )?;
        if let Some(candidate) = candidate.filter(|record| {
            record.is_active()
                && crate::memory::project_for_session(directory, &record.cutex_session_id)
                    .is_some_and(|project| project.as_str() == row.coordination_project_id)
        }) {
            let session = candidate.cutex_session_id.clone();
            require(!is_bound(&tx, &session)?, "binding_conflict")?;
            row.session_id = Some(session.clone());
            row.revision = row
                .revision
                .checked_add(1)
                .context("assistant revision overflow")?;
            Store::save(&tx, &row)?;
            tx.commit()?;
            return Ok(BindingRepair::Rebound(session));
        }
        // Retain the dangling identity as evidence. Never provision a new PA
        // merely because the old conversation could not be found.
        Ok(BindingRepair::Missing(previous.into()))
    })
}

#[cfg(test)]
#[path = "lifecycle_tests.rs"]
mod tests;

//! Local project requests. The roster owns membership and the Director term.
//! These records use neither delegation admission nor PA authority.
use crate::agent_management::{
    AgentManagementSnapshot, ProjectId, ProjectLifecycle, project_entry,
};
use crate::agent_bus::alarms::{ALARM_SYSTEM_SENDER, ALARM_VIEW_SCHEMA, Alarm};
use crate::app_server::external_input::view::StructuredView;
use crate::asks::store::AskError;
use crate::store::{db::StoreDb, domain::MEMBER_REQUESTS};
use anyhow::{Result, bail, ensure};
use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;

pub const TOOL: &str = "project_request";
pub const FEATURE: &str = "project-member-requests";
pub const CHANGED: &str = "cutex/projectMemberRequest/changed";
pub(crate) const NOTICE_OWNER: &str = "cutex.member-requests";
pub(crate) mod director_notice;
pub use director_notice::{is_director_wake, is_director_wake_id};
pub(crate) use director_notice::{DIRECTOR_NOTICE_OWNER, DIRECTOR_WAKE_PREFIX, deliver_director_notices, director_notice_is_current};
const LIVE: &str = "('pending','needsDetails','coordinating')";
const MAX_SUPPLEMENTS: usize = 8;
const MAX_OUTBOX_ATTEMPTS: u32 = 8;
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS member_request_settings(project TEXT PRIMARY KEY, enabled INTEGER NOT NULL, revision INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS member_requests(
    id TEXT PRIMARY KEY, project TEXT NOT NULL, requester TEXT NOT NULL, state TEXT NOT NULL,
    updated_at TEXT NOT NULL, row TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS member_requests_page ON member_requests(project,updated_at DESC,id DESC);
CREATE INDEX IF NOT EXISTS member_requests_own ON member_requests(project,requester,updated_at DESC,id DESC);
CREATE TABLE IF NOT EXISTS member_request_actions(
    actor TEXT NOT NULL, action TEXT NOT NULL, project TEXT NOT NULL, digest TEXT NOT NULL, receipt TEXT NOT NULL,
    PRIMARY KEY(actor,action)
);
CREATE TABLE IF NOT EXISTS member_request_replies(
    id TEXT PRIMARY KEY, project TEXT NOT NULL, recipient TEXT NOT NULL, text TEXT NOT NULL, due TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS member_request_due ON member_request_replies(due,id);
CREATE TABLE IF NOT EXISTS member_request_reply_views(
    id TEXT PRIMARY KEY REFERENCES member_request_replies(id) ON DELETE CASCADE, data TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS member_request_reply_retry(
    id TEXT PRIMARY KEY REFERENCES member_request_replies(id) ON DELETE CASCADE,
    attempts INTEGER NOT NULL, last_error TEXT NOT NULL, failed INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS member_request_director_events(
    seq INTEGER PRIMARY KEY AUTOINCREMENT, request TEXT NOT NULL UNIQUE, project TEXT NOT NULL, due INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS member_request_director_due ON member_request_director_events(project,seq);
CREATE TABLE IF NOT EXISTS member_request_director_batches(
    project TEXT PRIMARY KEY, payload TEXT NOT NULL, next_attempt INTEGER NOT NULL, attempts INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS member_request_cleanup(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), generation INTEGER NOT NULL
);";

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    enabled: bool,
    revision: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Request {
    request_id: String,
    project_id: String,
    requester_session_id: String,
    kind: String,
    text: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    supplements: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    delegation_id: Option<String>,
    state: String,
    revision: i64,
    created_at: String,
    updated_at: String,
    response: Option<Response>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    replies: Vec<Response>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Response {
    text: String,
    director_session_id: String,
    director_epoch: u64,
    revision: i64,
    at: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ReplyNotice {
    request_id: String,
    state: String,
    response: Response,
    #[serde(default)]
    supplement_hint: bool,
}

impl ReplyNotice {
    fn alarm_id(&self) -> String {
        format!("{}-{}", self.request_id, self.response.revision)
    }

    fn body(&self) -> String {
        let response = &self.response;
        let mut body = format!(
            "Project request {} · {} · revision {}\nDirector: {} (term {})\n{}",
            self.request_id, self.state, response.revision, response.director_session_id,
            response.director_epoch, response.text,
        );
        if self.supplement_hint {
            body.push_str("\n\nReply with project_request supplement.");
        }
        body
    }
}

/// Called after the runtime has authenticated the persisted queued alarm.
pub fn reply_alarm_view(alarm: &Alarm, recipient: &str) -> Result<Option<StructuredView>> {
    if alarm.owner != NOTICE_OWNER || alarm.to != recipient {
        return Ok(None);
    }
    let Some(data) = &alarm.system_notice_data else { return Ok(None) };
    let notice: ReplyNotice = serde_json::from_value(data.clone())?;
    ensure!(
        notice.alarm_id() == alarm.alarm_id && notice.body() == alarm.message,
        "project request reply alarm does not match its saved facts"
    );
    let mut data = serde_json::to_value(notice.response)?;
    data["requestId"] = json!(notice.request_id);
    data["state"] = json!(notice.state);
    data["sourceName"] = json!(ALARM_SYSTEM_SENDER);
    data["kind"] = json!("projectMemberRequestReply");
    data["code"] = json!("project_member_request_reply");
    let view = StructuredView { schema: ALARM_VIEW_SCHEMA.into(), data };
    view.canonical_json()?;
    Ok(Some(view))
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Kind {
    Decision,
    Staffing,
    Assistance,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Decision {
    Answer,
    Decline,
    Clarify,
    Coordinate,
}

#[derive(Clone, Deserialize)]
#[serde(
    tag = "op",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Operation {
    Submit {
        kind: Kind,
        text: String,
        #[serde(default)]
        link_current_delegation: bool,
    },
    List {
        project_id: Option<String>,
        state: Option<String>,
        cursor: Option<String>,
    },
    Respond {
        request_id: String,
        expected_revision: i64,
        expected_director_epoch: u64,
        decision: Decision,
        text: String,
    },
    Supplement {
        request_id: String,
        expected_revision: i64,
        text: String,
    },
    Withdraw {
        request_id: String,
        expected_revision: i64,
    },
}

fn path() -> Result<std::path::PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join("member-requests/requests.sqlite3"))
}

fn open(create: bool) -> Result<Option<Arc<StoreDb>>> {
    let path = path()?;
    if !create && !path.try_exists()? {
        return Ok(None);
    }
    crate::management::client_tokens::ensure_private_dir(
        path.parent().expect("database directory"),
    )?;
    crate::platform::ensure_private_sqlite(&path)?;
    let store = StoreDb::open_at(&MEMBER_REQUESTS, &path)?;
    if !store.read(|tx| Ok(tx.sql().table_exists(None, "member_request_cleanup")?))? {
        store.write(|tx| Ok(tx.sql().execute_batch(SCHEMA)?))?;
    }
    Ok(Some(store))
}

fn stored_settings(db: &Connection, project: &str) -> Result<Option<Settings>> {
    Ok(db
        .query_row(
            "SELECT enabled,revision FROM member_request_settings WHERE project=?1",
            [project],
            |r| {
                Ok(Settings {
                    enabled: r.get(0)?,
                    revision: r.get(1)?,
                })
            },
        )
        .optional()?)
}

fn settings(db: &Connection, project: &str) -> Result<Settings> {
    Ok(stored_settings(db, project)?.unwrap_or_default())
}

// An absent row has no revision. A project cleanup between authorization
// and insert must invalidate that observation even when no row was deleted.
// Keep only a database-wide generation, never a deleted project identifier.
fn cleanup_generation(db: &Connection) -> Result<i64> {
    Ok(db.query_row("SELECT generation FROM member_request_cleanup WHERE singleton=1",
        [], |r| r.get(0)).optional()?.unwrap_or(0))
}

/// Freeze the old selection before either server admits project creation or
/// routing. The legacy ID is used only by this migration. The row itself is
/// the completion marker, also understood by r340 after a rollback.
pub fn migrate_legacy_selection() -> Result<()> {
    let project = ProjectId::new("cutex-e".to_owned()).expect("valid legacy project id");
    let store = open(true)?.expect("create store");
    loop {
        let observed = store.read(|tx| {
            if stored_settings(tx.sql(), project.as_str())?.is_some() {
                return Ok(None);
            }
            cleanup_generation(tx.sql()).map(Some)
        })?;
        let Some(generation) = observed else { return Ok(()) };
        let choice = crate::asks::routing_policy::integration::with_authority(|snapshot| {
            Ok(legacy_choice(snapshot, &project))
        }).map_err(|e| anyhow::anyhow!("migrate project requests: {}", e.detail))?;
        let Some(enabled) = choice else { return Ok(()) };
        if store.write(|tx| pin_if_current(tx.sql(), &project, enabled, generation))? {
            return Ok(());
        }
    }
}

fn legacy_choice(snapshot: &AgentManagementSnapshot, project: &ProjectId) -> Option<bool> {
    if snapshot.project_tombstones.contains_key(project)
        || snapshot.project_states.get(project).is_some_and(|state| state.lifecycle == ProjectLifecycle::Removed)
        || crate::management::v2::project_delete::journal::is_running(snapshot, project)
    {
        return None;
    }
    // Pin off even when absent: a later project with the same ID must stay
    // off across restarts and rollback. An existing setting always wins.
    Some(project_entry(snapshot, project).is_some())
}

fn pin_if_current(db: &Connection, project: &ProjectId, enabled: bool, generation: i64) -> Result<bool> {
    #[cfg(test)]
    assert!(!crate::management::v2::control_timing::admission::under_authority());
    if cleanup_generation(db)? != generation { return Ok(false); }
    db.execute(
        "INSERT INTO member_request_settings(project,enabled,revision) VALUES(?1,?2,0)
         ON CONFLICT(project) DO NOTHING",
        params![project.as_str(), enabled],
    )?;
    Ok(true)
}

fn checked_project(snapshot: &AgentManagementSnapshot, project: &str) -> Result<ProjectId> {
    let project =
        ProjectId::new(project.to_owned()).map_err(|_| anyhow::anyhow!("invalid_request"))?;
    ensure!(
        project_entry(snapshot, &project)
            .is_some_and(|(_, state)| state.lifecycle == ProjectLifecycle::Active),
        "project_unavailable"
    );
    Ok(project)
}

fn seat<'a>(snapshot: &'a AgentManagementSnapshot, project: &ProjectId) -> Option<(&'a str, u64)> {
    snapshot.projects.get(project).map(|entry| {
        (
            entry.authorized_director_session.as_str(),
            entry.authority_epoch,
        )
    })
}

fn member(snapshot: &AgentManagementSnapshot, actor: &str, project: &ProjectId) -> bool {
    crate::memory::project_for_session(snapshot, actor).as_ref() == Some(project)
        && !crate::agent_management::pending_forget::contains(actor)
}

pub fn set_enabled(project: &str, enabled: bool, expected: i64) -> Result<Value, AskError> {
    let store = open(true).map_err(error)?.expect("create store");
    loop {
        let generation = store.read(|tx| cleanup_generation(tx.sql())).map_err(error)?;
        crate::asks::routing_policy::integration::with_authority(|snapshot| {
            let id = checked_project(snapshot, project).map_err(error)?;
            if crate::management::v2::project_delete::journal::is_running(snapshot, &id) {
                return Err(error(anyhow::anyhow!("project_unavailable")));
            }
            Ok(())
        })?;
        #[cfg(test)]
        if let Some(hook) = AFTER_SETTINGS_ADMISSION.with(|slot| slot.take()) {
            hook();
        }
        let result = store.write(|tx| {
            #[cfg(test)]
            assert!(!crate::management::v2::control_timing::admission::under_authority());
            let db = tx.sql();
            if cleanup_generation(db)? != generation { return Ok(None); }
            let current = settings(db, project)?;
            if current.revision != expected { bail!("revision_conflict") }
            if current.enabled == enabled { return Ok(Some(json!(current))); }
            let revision = expected.checked_add(1).ok_or_else(|| anyhow::anyhow!("revision_conflict"))?;
            db.execute("INSERT INTO member_request_settings VALUES(?1,?2,?3) ON CONFLICT(project) DO UPDATE SET enabled=excluded.enabled,revision=excluded.revision",
                params![project,enabled,revision])?;
            Ok(Some(json!(Settings { enabled, revision })))
        }).map_err(error)?;
        if let Some(result) = result { return Ok(result); }
    }
}

pub fn reject_director_delegation(
    snapshot: &AgentManagementSnapshot,
    requester: &str,
    target: &str,
) -> Result<(), AskError> {
    let Some(project) = crate::memory::project_for_session(snapshot, requester) else {
        return Ok(());
    };
    if requester == target
        || seat(snapshot, &project).is_none_or(|(director, _)| director != target)
    {
        return Ok(());
    }
    if enabled_for_project(project.as_str())? {
        return Err(AskError::new("director_request_required", "Use project_request to ask your Project Director for a decision or help. No new delegation was admitted.")
            .with(json!({"projectId":project,"tool":TOOL})));
    }
    Ok(())
}

pub fn enabled_for_member(
    snapshot: &AgentManagementSnapshot,
    actor: &str,
) -> Result<bool, AskError> {
    let Some(project) = crate::memory::project_for_session(snapshot, actor) else {
        return Ok(false);
    };
    if seat(snapshot, &project).is_some_and(|(director, _)| director == actor) {
        return Ok(false);
    }
    enabled_for_project(project.as_str())
}

fn enabled_for_project(project: &str) -> Result<bool, AskError> {
    open(false)
        .and_then(|db| match db {
            Some(db) => db.read(|tx| Ok(settings(tx.sql(), project)?.enabled)),
            None => Ok(Settings::default().enabled),
        })
        .map_err(error)
}

fn page(
    db: &Connection,
    project: &str,
    actor: Option<&str>,
    all: bool,
    cursor: Option<&str>,
) -> Result<(Vec<Request>, Option<String>)> {
    let (at, id) = cursor
        .map(|cursor| {
            cursor
                .split_once('|')
                .ok_or_else(|| anyhow::anyhow!("invalid_request"))
        })
        .transpose()?
        .unwrap_or(("", ""));
    ensure!(at.len() <= 40 && id.len() <= 80, "invalid_request");
    let sql = format!("SELECT row FROM member_requests WHERE project=?1 AND (?2 IS NULL OR requester=?2)
        AND (?3 OR state IN {LIVE}) AND (?4='' OR (updated_at,id)<(?4,?5)) ORDER BY updated_at DESC,id DESC LIMIT 51");
    let mut query = db.prepare_cached(&sql)?;
    let rows = query.query_map(params![project, actor, all, at, id], |row| {
        row.get::<_, String>(0)
    })?;
    let mut items = rows
        .map(|row| Ok(serde_json::from_str::<Request>(&row?)?))
        .collect::<Result<Vec<_>>>()?;
    let more = items.len() > 50;
    items.truncate(50);
    let next = items
        .last()
        .filter(|_| more)
        .map(|p| format!("{}|{}", p.updated_at, p.request_id));
    Ok((items, next))
}

pub fn read(
    project: &str,
    actor: Option<&str>,
    all: bool,
    cursor: Option<&str>,
) -> Result<Value, AskError> {
    let result = (|| -> Result<Value> {
        let snapshot = crate::memory::load_agent_management_directory()?;
        let id = checked_project(&snapshot, project)?;
        let director = seat(&snapshot, &id);
        if let Some(actor) = actor {
            ensure!(
                director.is_some_and(|(director, _)| director == actor)
                    || member(&snapshot, actor, &id),
                "forbidden"
            );
        }
        let view = |settings: Settings, items: Vec<Request>, cursor: Option<String>| {
            json!({
                "projectId":project, "settings":settings,
                "director":director.map(|(session,epoch)|json!({"sessionId":session,"epoch":epoch})),
                "items":items,"nextCursor":cursor
            })
        };
        let Some(store) = open(false)? else {
            return Ok(view(Settings::default(), vec![], None));
        };
        store.read(|tx| {
            let db = tx.sql();
            let restricted =
                actor.filter(|actor| director.is_none_or(|(session, _)| session != *actor));
            let (items, next) = page(db, project, restricted, all, cursor)?;
            Ok(view(settings(db, project)?, items, next))
        })
    })();
    result.map_err(error)
}

fn load(db: &Connection, id: &str) -> Result<(String, Request)> {
    let row = db
        .query_row("SELECT row FROM member_requests WHERE id=?1", [id], |row| {
            row.get::<_, String>(0)
        })
        .optional()?
        .ok_or_else(|| anyhow::anyhow!("request_not_found"))?;
    let request: Request = serde_json::from_str(&row)?;
    ensure!(request.request_id == id, "request_not_found");
    Ok((row, request))
}

#[derive(Debug)]
struct InvalidText(String);

impl std::fmt::Display for InvalidText {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for InvalidText {}

fn text(input: &str) -> Result<String> {
    let input = input.trim();
    if input.is_empty() || input.len() > 3200 {
        return Err(InvalidText(format!(
            "text must contain 1–3200 UTF-8 bytes after trimming. Received {} bytes.",
            input.len()
        )).into());
    }
    if input.chars().any(|c| c.is_control() && c != '\n' && c != '\t') {
        return Err(InvalidText("text contains an unsupported control character. Use line feeds for new lines.".into()).into());
    }
    Ok(input.to_owned())
}

pub fn definition() -> Value {
    json!({"name":TOOL,"description":"Ask your local Project Director for a decision, staffing, or help. Submit and supplement queue a notice for the Director. To respond, first list the requests. Supply requestId, expectedRevision (items[].revision), expectedDirectorEpoch (director.epoch), decision, and text. Continue existing delegation questions in their own thread.",
    "inputSchema":{"type":"object","required":["op"],"additionalProperties":false,"properties":{
        "op":{"type":"string","enum":["submit","list","respond","supplement","withdraw"]},
        "kind":{"type":"string","enum":["decision","staffing","assistance"]},
        "text":{"type":"string","description":"The question, decision or response. Up to 3200 UTF-8 bytes."},
        "linkCurrentDelegation":{"type":"boolean"},"projectId":{"type":"string","description":"List in this project. Defaults to your project or unique Director seat."},
        "state":{"type":"string","enum":["pending","all"]},"cursor":{"type":"string"},
        "requestId":{"type":"string"},"expectedRevision":{"type":"integer","minimum":1},
        "expectedDirectorEpoch":{"type":"integer","minimum":1,"description":"Required for respond. Copy director.epoch from the latest list response."},
        "decision":{"type":"string","enum":["answer","decline","clarify","coordinate"]},"action_id":{"type":"string"}
    }}})
}

#[cfg(test)]
thread_local! {
    static AFTER_SETTINGS_ADMISSION: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    pub(crate) static AFTER_REQUEST_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    pub(crate) static AFTER_REQUEST_ADMISSION: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

pub fn call(
    world: &dyn crate::asks::scheduler::SchedulerWorld,
    actor: &str,
    action: &str,
    args: Value,
    current_delegation: Option<(&str, &str)>,
    now: DateTime<Utc>,
) -> Result<Value, AskError> {
    let operation: Operation = serde_json::from_value(args.clone())
        .map_err(|err| AskError::new("invalid_arguments", format!("Invalid project_request arguments. {err}.")))?;
    if let Operation::List {
        project_id,
        state,
        cursor,
    } = operation
    {
        let project = match project_id {
            Some(project) => project,
            None => {
                let snapshot = crate::memory::load_agent_management_directory().map_err(error)?;
                let director =
                    crate::asks::directory::Directory::director_projects(&snapshot, actor);
                if director.len() > 1 {
                    return Err(error(anyhow::anyhow!("invalid_request")));
                }
                director
                    .into_iter()
                    .next()
                    .or_else(|| {
                        crate::memory::project_for_session(&snapshot, actor)
                            .map(|id| id.as_str().to_owned())
                    })
                    .ok_or_else(|| error(anyhow::anyhow!("project_unavailable")))?
            }
        };
        let all = match state.as_deref() {
            None | Some("pending") => false,
            Some("all") => true,
            _ => return Err(error(anyhow::anyhow!("invalid_request"))),
        };
        return read(&project, Some(actor), all, cursor.as_deref());
    }
    let digest = crate::approvals::request_digest(&args);
    let store = open(true).map_err(error)?.expect("create store");
    // Take the exact row to be authorized, then
    // check current membership and Director term at the admission fence.
    // The writer must still see those same bytes; it cannot resurrect a
    // deleted request or apply an old decision to a replacement.
    let prepared = match &operation {
        Operation::Respond { request_id, .. } | Operation::Supplement { request_id, .. }
        | Operation::Withdraw { request_id, .. } => store.read(|tx| load(tx.sql(), request_id))
            .map(|(original, request)| Prepared::Update { original, request }),
        Operation::Submit { .. } => prepare_submit(&store, actor),
        Operation::List { .. } => unreachable!("list is read separately"),
    };
    #[cfg(test)]
    if let Some(hook) = AFTER_REQUEST_READ.with(|slot| slot.take()) {
        hook();
    }
    let roster = crate::agent_management::AgentManagementStore::open_default().map_err(error)?;
    let mut prepared = prepared;
    let mut retries = 0;
    let (receipt, changed) = loop {
        // Capture before the fenced check so an unchanged version covers
        // admission through the last statement of the member transaction.
        let current = roster.presence_directory_probe().map_err(probe_error).map_err(error)?;
        let deleted = crate::agent_management::pending_forget::Prepared::read()
            .map_err(error)?.ok_or_else(authority_busy)?;
        // Delay any business error until after the receipt check. A duplicate
        // must replay even if the original Director has since left the seat.
        let admission = crate::asks::routing_policy::integration::try_with_authority_for_world(world,
            |snapshot| Ok(prepared.and_then(|p| authorize(snapshot, actor, &operation, p))))?
            .ok_or_else(authority_busy)?;
        #[cfg(test)]
        if let Some(hook) = AFTER_REQUEST_ADMISSION.with(|slot| slot.take()) {
            hook();
        }
        let mut stale = None;
        let result = store.write(|tx| {
            let db = tx.sql();
            #[cfg(test)]
            assert!(!crate::management::v2::control_timing::admission::under_authority());
            let replay = db.query_row("SELECT digest,receipt FROM member_request_actions WHERE actor=?1 AND action=?2",
                params![actor,action], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()?;
            if let Some((old, receipt)) = replay {
                ensure!(old == digest, "action_id_conflict");
                return Ok((serde_json::from_str(&receipt)?, false));
            }
            let wake_director = matches!(&operation, Operation::Submit { .. } | Operation::Supplement { .. });
            let admitted = admission?;
            let request = apply(db, &admitted, actor, operation.clone(), current_delegation, now)?;
            if wake_director {
                director_notice::enqueue(db, &request, now)?;
            } else {
                director_notice::clear_request(db, &request.request_id)?;
            }
            let delivery = if wake_director { "directorInbox" }
                else if request.response.as_ref().is_some_and(|response|response.revision==request.revision) { "replyQueued" }
                else { "updated" };
            let receipt = json!({"request":request,"registered":true,"deliveryState":delivery});
            db.execute("INSERT INTO member_request_actions VALUES (?1,?2,?3,?4,?5)",
                params![actor,action,request.project_id,digest,serde_json::to_string(&receipt)?])?;
            // The writer may have waited behind another process. Check the same
            // roster identity and deletion marker immediately before commit.
            // Never open a roster DB or wait for lifecycle inside this writer.
            if !current().map_err(probe_error)? || !deleted.current()? {
                stale = Some(admitted);
                bail!("authority_changed");
            }
            Ok((receipt,true))
        });
        if let Some(original) = stale {
            // StoreDb has rolled back every write, including the outbox and
            // action id. Keep the exact original input across reauthorization.
            if retries >= 2 { return Err(authority_busy()); }
            retries += 1;
            prepared = Ok(original);
            continue;
        }
        break result.map_err(error)?;
    };
    if changed {
        if let Some(project) = receipt["request"]["projectId"].as_str() {
            publish(project);
        }
    }
    Ok(receipt)
}

fn authority_busy() -> AskError {
    AskError::new("project_authority_busy",
        "Project authority is changing. This is not a refusal. Retry this action.")
}

fn probe_error(err: anyhow::Error) -> anyhow::Error {
    if crate::management::v2::hot_store::ask_changes::PauseReader::busy(&err) {
        return crate::asks::pause_admission::Deferred.into();
    }
    err
}

enum Prepared {
    Submit { project: ProjectId, settings: Settings },
    Update { original: String, request: Request },
}

// This nonblocking directory lookup is a hint for a keyed settings read.
// Only the fenced roster can authorize the project and member. A change
// of project or a disable/re-enable cycle invalidates the prepared input.
fn prepare_submit(store: &StoreDb, actor: &str) -> Result<Prepared> {
    let snapshot = crate::agent_management::AgentManagementStore::open_default()?
        .try_authority_directory().map_err(probe_error)?.ok_or(crate::asks::pause_admission::Deferred)?;
    let project = crate::memory::project_for_session(&snapshot, actor)
        .ok_or_else(|| anyhow::anyhow!("project_unavailable"))?;
    let settings = store.read(|tx| settings(tx.sql(), project.as_str()))?;
    Ok(Prepared::Submit { project, settings })
}

fn authorize(
    snapshot: &AgentManagementSnapshot,
    actor: &str,
    op: &Operation,
    prepared: Prepared,
) -> Result<Prepared> {
    #[cfg(test)]
    assert!(crate::management::v2::control_timing::admission::under_authority());
    let request = match &prepared {
        Prepared::Submit { project, settings } => {
            ensure!(matches!(op, Operation::Submit { .. }), "invalid_request");
            checked_project(snapshot, project.as_str())?;
            ensure!(member(snapshot, actor, project), "forbidden");
            ensure!(settings.enabled, "requests_disabled");
            let (director, _) = seat(snapshot, project).ok_or_else(|| anyhow::anyhow!("director_unavailable"))?;
            ensure!(director != actor, "forbidden");
            return Ok(prepared);
        }
        Prepared::Update { request, .. } => request,
    };
    match op {
        Operation::Respond { expected_director_epoch, .. } => {
            let project = checked_project(snapshot, &request.project_id)?;
            let (director, epoch) =
                seat(snapshot, &project).ok_or_else(|| anyhow::anyhow!("director_unavailable"))?;
            ensure!(director == actor, "forbidden");
            ensure!(epoch == *expected_director_epoch, "director_changed");
        }
        Operation::Supplement { .. } => {
            ensure!(request.requester_session_id == actor, "forbidden");
            let project = checked_project(snapshot, &request.project_id)?;
            ensure!(member(snapshot, actor, &project), "forbidden");
        }
        Operation::Withdraw { .. } => ensure!(request.requester_session_id == actor, "forbidden"),
        _ => bail!("invalid_request"),
    }
    Ok(prepared)
}

fn apply(
    db: &Connection,
    admitted: &Prepared,
    actor: &str,
    op: Operation,
    current_delegation: Option<(&str, &str)>,
    now: DateTime<Utc>,
) -> Result<Request> {
    let at = crate::asks::now_rfc3339(now);
    let original = match admitted {
        Prepared::Submit { .. } => None,
        Prepared::Update { original, request } => {
            let current: Option<String> = db.query_row(
                "SELECT row FROM member_requests WHERE id=?1 AND project=?2 AND requester=?3",
                params![request.request_id, request.project_id, request.requester_session_id],
                |r| r.get(0),
            ).optional()?;
            ensure!(current.is_some(), "request_not_found");
            ensure!(current.as_ref() == Some(original), "revision_conflict");
            current
        }
    };
    let request = match (op, admitted) {
        (Operation::Submit {
            kind,
            text: brief,
            link_current_delegation,
        }, Prepared::Submit { project, settings: observed }) => {
            let current = settings(db, project.as_str())?;
            ensure!(current.enabled, "requests_disabled");
            ensure!(current.revision == observed.revision, "settings_changed");
            let own_open: i64 = db.query_row(&format!("SELECT count(*) FROM member_requests WHERE project=?1 AND requester=?2 AND state IN {LIVE}"),
                params![project.as_str(),actor], |r| r.get(0))?;
            ensure!(own_open < 20, "request_limit");
            let delegation_id = if link_current_delegation {
                Some(
                    current_delegation
                        .filter(|(_, scope)| *scope == project.as_str())
                        .ok_or_else(|| anyhow::anyhow!("delegation_unavailable"))?
                        .0
                        .to_owned(),
                )
            } else {
                None
            };
            Request {
                request_id: format!("prq-{}", uuid::Uuid::new_v4().simple()),
                project_id: project.as_str().into(),
                requester_session_id: actor.into(),
                kind: serde_json::to_value(kind)?.as_str().expect("kind").into(),
                text: text(&brief)?,
                supplements: Vec::new(),
                delegation_id,
                state: "pending".into(),
                revision: 1,
                created_at: at.clone(),
                updated_at: at,
                response: None,
                replies: vec![],
            }
        }
        (Operation::Respond {
            expected_revision,
            expected_director_epoch,
            decision,
            text: response,
            ..
        }, Prepared::Update { request, .. }) => {
            let mut request = request.clone();
            change(&mut request, expected_revision, &at)?;
            request.state = match decision {
                Decision::Answer => "answered",
                Decision::Decline => "declined",
                Decision::Clarify => "needsDetails",
                Decision::Coordinate => "coordinating",
            }
            .into();
            let response = Response {
                text: text(&response)?,
                director_session_id: actor.into(),
                director_epoch: expected_director_epoch,
                revision: request.revision,
                at: at.clone(),
            };
            let notice = ReplyNotice {
                request_id: request.request_id.clone(),
                state: request.state.clone(),
                response: response.clone(),
                supplement_hint: request.state == "needsDetails",
            };
            let alarm_id = notice.alarm_id();
            db.execute(
                "INSERT INTO member_request_replies VALUES (?1,?2,?3,?4,?5)",
                params![
                    alarm_id,
                    request.project_id,
                    request.requester_session_id,
                    notice.body(),
                    at
                ],
            )?;
            db.execute("INSERT INTO member_request_reply_views (id,data) VALUES (?1,?2)",
                params![alarm_id, serde_json::to_string(&notice)?])?;
            if let Some(previous) = request.response.replace(response) {
                request.replies.push(previous);
            }
            request
        }
        (Operation::Supplement {
            expected_revision,
            text: more,
            ..
        }, Prepared::Update { request, .. }) => {
            let mut request = request.clone();
            change(&mut request, expected_revision, &at)?;
            ensure!(request.supplements.len() < MAX_SUPPLEMENTS, "supplement_limit");
            request.supplements.push(text(&more)?);
            request.state = "pending".into();
            request
        }
        (Operation::Withdraw { expected_revision, .. }, Prepared::Update { request, .. }) => {
            let mut request = request.clone();
            change(&mut request, expected_revision, &at)?;
            request.state = "withdrawn".into();
            request
        }
        _ => bail!("invalid_request"),
    };
    let row = serde_json::to_string(&request)?;
    if let Some(original) = original {
        let changed = db.execute("UPDATE member_requests SET state=?4,updated_at=?5,row=?6
            WHERE id=?1 AND project=?2 AND requester=?3 AND row=?7",
            params![request.request_id,request.project_id,request.requester_session_id,request.state,request.updated_at,row,original])?;
        ensure!(changed == 1, "revision_conflict");
    } else {
        db.execute("INSERT INTO member_requests VALUES (?1,?2,?3,?4,?5,?6)",
            params![request.request_id,request.project_id,request.requester_session_id,request.state,request.updated_at,row])?;
    }
    Ok(request)
}

fn change(request: &mut Request, expected: i64, at: &str) -> Result<()> {
    ensure!(request.revision == expected, "revision_conflict");
    ensure!(
        matches!(
            request.state.as_str(),
            "pending" | "needsDetails" | "coordinating"
        ),
        "request_closed"
    );
    request.revision += 1;
    request.updated_at = at.into();
    Ok(())
}

pub fn publish(project: &str) {
    if let Err(error) = crate::management::v2::member_requests::publish(project) {
        eprintln!("member request change event: {error:#}");
    }
}

pub fn deliver_replies() -> Result<()> {
    let Some(store) = open(false)? else {
        return Ok(());
    };
    let now = Utc::now();
    let due = store.read(|tx| {
        let mut q = tx.sql().prepare("SELECT replies.id,replies.recipient,replies.text,views.data,COALESCE(retry.attempts,0)
            FROM member_request_replies AS replies LEFT JOIN member_request_reply_views AS views ON views.id=replies.id
            LEFT JOIN member_request_reply_retry AS retry ON retry.id=replies.id
            WHERE replies.due<=?1 AND COALESCE(retry.failed,0)=0 ORDER BY replies.due,replies.id LIMIT 8")?;
        let rows = q.query_map([crate::asks::now_rfc3339(now)], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,Option<String>>(3)?,r.get::<_,u32>(4)?)))?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    })?;
    for (id, recipient, body, data, previous_attempts) in due {
        let delivery = (|| -> Result<()> {
            let data = data.as_deref().map(serde_json::from_str).transpose()?;
            crate::agent_bus::alarms::set_system_notice_with_data(NOTICE_OWNER, &id, &recipient, &body, data.as_ref())?;
            Ok(())
        })();
        match delivery {
            Ok(()) => store.write(|tx| {
                tx.sql().execute("DELETE FROM member_request_replies WHERE id=?1", [&id])?;
                Ok(())
            })?,
            Err(error) => {
                let attempts = previous_attempts + 1;
                let failed = attempts >= MAX_OUTBOX_ATTEMPTS
                    || crate::personal_assistants::host::notice_recipient_gone(&recipient, attempts.into());
                let last_error: String = format!("{error:#}").chars().take(512).collect();
                let due = crate::asks::now_rfc3339(now + chrono::Duration::seconds(reply_retry_seconds(attempts.into())));
                store.write(|tx| {
                    let db = tx.sql();
                    let updated = db.execute("UPDATE member_request_replies SET due=?2 WHERE id=?1", params![id, due])?;
                    if updated != 0 {
                        db.execute("INSERT INTO member_request_reply_retry (id,attempts,last_error,failed) VALUES (?1,?2,?3,?4)
                            ON CONFLICT(id) DO UPDATE SET attempts=excluded.attempts,last_error=excluded.last_error,failed=excluded.failed",
                            params![id, attempts, last_error, failed])?;
                    }
                    Ok(())
                })?;
                if attempts == 1 || failed {
                    let outcome = if failed { "failed" } else { "deferred" };
                    eprintln!("Project request reply {id} {outcome}, attempt {attempts}: {last_error}");
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn reply_retry_seconds(attempts: u64) -> i64 {
    (30 * (1_i64 << attempts.saturating_sub(1).min(6))).min(1800)
}

#[cfg(test)]
#[test]
fn member_requests_outbox_failure_is_deferred_and_abandoned_after_the_limit() {
    let _home = crate::config::paths::test_home_env_lock();
    let store = open(true).unwrap().unwrap();
    let id = format!("prq-outbox-test-{}", uuid::Uuid::new_v4().simple());
    let past = "2000-01-01T00:00:00Z";
    store.write(|tx| {
        tx.sql().execute("INSERT INTO member_request_replies VALUES (?1,'outbox-fixture','invalid-target','reply',?2)", params![id, past])?;
        Ok(())
    }).unwrap();
    let state = || store.read(|tx| {
        Ok(tx.sql().query_row("SELECT attempts,failed,last_error,due
            FROM member_request_reply_retry JOIN member_request_replies USING (id) WHERE id=?1", [&id], |r| {
            Ok((r.get::<_,u32>(0)?,r.get::<_,bool>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?))
        })?)
    }).unwrap();
    deliver_replies().unwrap();
    let deferred = state();
    assert_eq!((deferred.0, deferred.1), (1,false));
    assert!(!deferred.2.is_empty());
    assert!(deferred.3.as_str() > past);
    assert_eq!(reply_retry_seconds(2), 60);
    assert_eq!(reply_retry_seconds(100), 1800);
    store.write(|tx| {
        tx.sql().execute("UPDATE member_request_replies SET due=?2 WHERE id=?1", params![id, past])?;
        tx.sql().execute("UPDATE member_request_reply_retry SET attempts=?2 WHERE id=?1", params![id, MAX_OUTBOX_ATTEMPTS - 1])?;
        Ok(())
    }).unwrap();
    deliver_replies().unwrap();
    let failed = state();
    assert_eq!((failed.0, failed.1), (MAX_OUTBOX_ATTEMPTS,true));
    store.write(|tx| {
        tx.sql().execute("UPDATE member_request_replies SET due=?2 WHERE id=?1", params![id, past])?;
        Ok(())
    }).unwrap();
    deliver_replies().unwrap();
    assert_eq!(state().0, MAX_OUTBOX_ATTEMPTS);
    store.write(|tx| {
        tx.sql().execute("DELETE FROM member_request_replies WHERE id=?1", [&id])?;
        Ok(())
    }).unwrap();
}

pub fn director_pending(actor: &str) -> Result<Vec<Value>> {
    let Some(store) = open(false)? else {
        return Ok(vec![]);
    };
    let roster = crate::memory::load_agent_management_directory()?;
    let projects = crate::asks::directory::Directory::director_projects(&roster, actor);
    store.read(|tx| projects.iter().map(|project| {
        let count: i64 = tx.sql().query_row("SELECT count(*) FROM member_requests WHERE project=?1 AND state IN ('pending','coordinating')",
            [project], |r| r.get(0))?;
        Ok(json!({"projectId":project,"pending":count}))
    }).filter(|row: &Result<Value>| row.as_ref().is_ok_and(|row| row["pending"].as_i64().is_some_and(|n| n>0)) || row.is_err()).collect())
}

pub fn remove_project(project: &str) -> Result<()> {
    let Some(store) = open(false)? else {
        return Ok(());
    };
    store.write(|tx| {
        let next = cleanup_generation(tx.sql())?.checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("member request cleanup generation exhausted"))?;
        tx.sql().execute("INSERT INTO member_request_cleanup VALUES(1,?1)
            ON CONFLICT(singleton) DO UPDATE SET generation=excluded.generation", [next])?;
        for table in [
            "member_request_director_events",
            "member_request_director_batches",
            "member_request_replies",
            "member_request_actions",
            "member_requests",
            "member_request_settings",
        ] {
            tx.sql()
                .execute(&format!("DELETE FROM {table} WHERE project=?1"), [project])?;
        }
        Ok(())
    })
}

pub fn project_inventory(project: &str) -> Result<Option<u64>> {
    let Some(store) = open(false)? else {
        return Ok(None);
    };
    store.read(|tx| {
        let count: i64 = tx.sql().query_row(
            "SELECT
            (SELECT count(*) FROM member_requests WHERE project=?1) +
            (SELECT count(*) FROM member_request_actions WHERE project=?1) +
            (SELECT count(*) FROM member_request_replies WHERE project=?1) +
            (SELECT count(*) FROM member_request_settings WHERE project=?1)",
            [project],
            |row| row.get(0),
        )?;
        Ok((count > 0).then_some(count as u64))
    })
}

fn error(error: anyhow::Error) -> AskError {
    if crate::asks::pause_admission::is_deferred(&error) {
        return authority_busy();
    }
    if let Some(error) = error.downcast_ref::<InvalidText>() {
        return AskError::new("invalid_arguments", error.to_string());
    }
    let (code, detail) = match error.to_string().as_str() {
        "invalid_request" => (
            "invalid_arguments",
            "Check the request fields and text (1–3200 UTF-8 bytes).",
        ),
        "forbidden" => (
            "forbidden",
            "This request belongs to its requester and the current Project Director.",
        ),
        "project_unavailable" => (
            "project_unavailable",
            "An active local project is required.",
        ),
        "director_unavailable" => (
            "director_unavailable",
            "The project has no current Director. Use your existing owner contact when available.",
        ),
        "director_changed" => (
            "director_changed",
            "The Director term has changed. Read the current request again.",
        ),
        "revision_conflict" => (
            "revision_conflict",
            "The request has changed. Read its current revision.",
        ),
        "settings_changed" => (
            "revision_conflict",
            "Project request settings changed. Retry this submission.",
        ),
        "request_not_found" => ("request_not_found", "The request is unavailable."),
        "request_closed" => ("request_closed", "The request has already been closed."),
        "requests_disabled" => (
            "requests_disabled",
            "Project requests are disabled for new submissions.",
        ),
        "request_limit" => (
            "request_limit",
            "You have 20 open requests in this project. Withdraw an obsolete request first.",
        ),
        "supplement_limit" => (
            "supplement_limit",
            "This request already has eight supplements. Submit a new request if more detail is needed.",
        ),
        "action_id_conflict" => (
            "action_id_conflict",
            "This action ID was used for a different project request.",
        ),
        "delegation_unavailable" => (
            "delegation_unavailable",
            "There is no current verified delegation to link.",
        ),
        _ => (
            "project_requests_unavailable",
            "Project request storage is unavailable.",
        ),
    };
    AskError::new(code, detail)
}

#[cfg(test)]
mod legacy_selection_tests {
    use super::*;
    use crate::agent_management::{ProjectStateRecord, ProjectTombstone};
    use crate::role_revision::Rfc3339;

    fn pin_selection(db: &Connection, snapshot: &AgentManagementSnapshot, project: &ProjectId) -> Result<()> {
        if let Some(enabled) = legacy_choice(snapshot, project) {
            assert!(pin_if_current(db, project, enabled, cleanup_generation(db)?)?);
        }
        Ok(())
    }

    fn fixture() -> (Connection, AgentManagementSnapshot, ProjectId) {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        let id = ProjectId::new("cutex-e".to_owned()).unwrap();
        (db, AgentManagementSnapshot::empty(), id)
    }

    fn add_project(snapshot: &mut AgentManagementSnapshot, id: &ProjectId) {
        let at = Rfc3339::new("2026-12-20T00:00:00Z").unwrap();
        snapshot.project_states.insert(id.clone(), ProjectStateRecord {
            project_id: id.clone(),
            lifecycle: ProjectLifecycle::Active,
            revision: 1,
            created_at: at.clone(),
            updated_at: at,
            archived_at: None,
            workspace_root: None,
            last_director_epoch: None,
            allow_director_ultrafast: false,
        });
    }

    // r340 reads the same columns and enables the pilot if the row is absent.
    fn rollback(db: &Connection, id: &ProjectId) -> (bool, i64) {
        db.query_row(
            "SELECT enabled,revision FROM member_request_settings WHERE project=?1",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional().unwrap().unwrap_or((true, 0))
    }

    #[test]
    fn same_id_created_after_migration_stays_off_on_restart_and_rollback() {
        let (db, mut roster, id) = fixture();
        assert!(!settings(&db, id.as_str()).unwrap().enabled);
        pin_selection(&db, &roster, &id).unwrap();
        add_project(&mut roster, &id);
        pin_selection(&db, &roster, &id).unwrap();
        assert!(!settings(&db, id.as_str()).unwrap().enabled);
        assert_eq!(rollback(&db, &id), (false, 0));
    }

    #[test]
    fn upgrade_pins_existing_pilot_and_preserves_explicit_revisions() {
        let (db, mut roster, id) = fixture();
        add_project(&mut roster, &id);
        pin_selection(&db, &roster, &id).unwrap();
        assert!(stored_settings(&db, id.as_str()).unwrap().unwrap().enabled);
        assert_eq!(rollback(&db, &id), (true, 0));
        assert!(!settings(&db, "unrelated").unwrap().enabled);
        for (enabled, revision) in [(false, 1_i64), (true, 2)] {
            db.execute("UPDATE member_request_settings SET enabled=?1,revision=?2 WHERE project=?3",
                params![enabled, revision, id.as_str()]).unwrap();
            pin_selection(&db, &roster, &id).unwrap();
            assert_eq!(rollback(&db, &id), (enabled, revision));
        }
    }

    #[test]
    fn member_requests_legacy_roster_must_migrate_before_authorization() {
        use crate::asks::pause_admission::{Admission, try_with_authority};
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
        let absent = roster.presence_directory_probe().unwrap();
        assert!(absent().unwrap());
        let (_, mut legacy, id) = fixture();
        add_project(&mut legacy, &id);
        crate::config::atomic::write_private_pretty_json_atomic(
            &roster.root().join("agent-management-v1.json"), &legacy, "legacy roster fixture",
        ).unwrap();
        assert!(roster.open_directory_revision_probe().unwrap().is_none());
        assert!(!absent().unwrap());
        // The first admission can migrate. It must not expose unversioned
        // legacy data to the callback, including after a restored JSON file.
        let first = try_with_authority::<()>(|_| panic!("admitted legacy roster")).unwrap();
        assert_eq!(first, Admission::Deferred);
        assert!(roster.open_directory_revision_probe().unwrap().is_some());
        let second = try_with_authority(|snapshot| checked_project(snapshot, id.as_str())).unwrap();
        assert_eq!(second, Admission::Ready(id));
    }

    #[test]
    fn member_requests_cleanup_invalidates_absent_setting_before_insert() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
        let id = ProjectId::new("cutex-e".to_owned()).unwrap();
        {
            let _guard = roster.lock_mutations().unwrap();
            roster.with_state(true, |mut state| {
                add_project(&mut state, &id);
                Ok((state, (), true))
            }).unwrap();
        }
        let store = open(true).unwrap().unwrap();
        let old = store.read(|tx| cleanup_generation(tx.sql())).unwrap();
        let project = id.clone();
        AFTER_SETTINGS_ADMISSION.with(|slot| slot.replace(Some(Box::new(move || {
            assert!(!crate::platform::lock_accounting::thread_holds_file_lock());
            std::thread::spawn(move || {
                let _guard = roster.lock_mutations().unwrap();
                roster.with_state(true, |mut state| {
                    state.extra.insert(format!("project_delete_v1:project:{project}"),
                        json!({"state": "running"}));
                    Ok((state, (), true))
                }).unwrap();
                // No settings row either before or after the cleanup.
                remove_project(project.as_str()).unwrap();
            }).join().unwrap();
        }))));
        let err = set_enabled(id.as_str(), true, 0).unwrap_err();
        assert_eq!(err.code, "project_unavailable");
        assert!(!store.write(|tx| pin_if_current(tx.sql(), &id, true, old)).unwrap());
        migrate_legacy_selection().unwrap();
        assert_eq!(project_inventory(id.as_str()).unwrap(), None);
    }

    #[test]
    fn member_requests_unrelated_cleanup_rechecks_setting_and_preserves_cas() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
        let id = ProjectId::new("unrelated-test".to_owned()).unwrap();
        {
            let _guard = roster.lock_mutations().unwrap();
            roster.with_state(true, |mut state| {
                add_project(&mut state, &id);
                Ok((state, (), true))
            }).unwrap();
        }
        let retried = std::rc::Rc::new(std::cell::Cell::new(false));
        let second = retried.clone();
        AFTER_SETTINGS_ADMISSION.with(|slot| slot.replace(Some(Box::new(move || {
            remove_project("other").unwrap();
            AFTER_SETTINGS_ADMISSION.with(|slot| slot.replace(Some(Box::new(move || second.set(true)))));
        }))));
        assert_eq!(set_enabled(id.as_str(), true, 0).unwrap()["revision"], 1);
        assert!(retried.get());
        assert_eq!(set_enabled(id.as_str(), true, 1).unwrap()["revision"], 1);
        assert_eq!(set_enabled(id.as_str(), false, 0).unwrap_err().code, "revision_conflict");
    }

    #[test]
    fn deletion_cannot_resurrect_the_compatibility_row() {
        let (db, mut roster, id) = fixture();
        add_project(&mut roster, &id);
        let key = format!("project_delete_v1:project:{id}");
        roster.extra.insert(key.clone(), json!({"state": "running"}));
        pin_selection(&db, &roster, &id).unwrap();
        assert!(stored_settings(&db, id.as_str()).unwrap().is_none());
        roster.extra.remove(&key);
        roster.project_states.remove(&id);
        roster.project_tombstones.insert(id.clone(), ProjectTombstone {
            project_id: id.clone(),
            final_revision: 2,
            final_authority_epoch: 1,
            removed_at: Rfc3339::new("2026-12-20T00:00:00Z").unwrap(),
            removed_by_human_management: true,
        });
        pin_selection(&db, &roster, &id).unwrap();
        assert!(stored_settings(&db, id.as_str()).unwrap().is_none());
    }
}

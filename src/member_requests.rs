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
const PILOT: &str = "cutex-e";
pub(crate) const NOTICE_OWNER: &str = "cutex.member-requests";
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
);";

#[derive(Debug, Serialize, Deserialize)]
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

#[derive(Deserialize)]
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
    drop(crate::platform::file_lock::open_private(&path, true)?);
    let store = StoreDb::open_at(&MEMBER_REQUESTS, &path)?;
    if !store.read(|tx| Ok(tx.sql().table_exists(None, "member_request_reply_retry")?))? {
        store.write(|tx| Ok(tx.sql().execute_batch(SCHEMA)?))?;
    }
    Ok(Some(store))
}

fn defaults(project: &str) -> Settings {
    Settings {
        enabled: project == PILOT,
        revision: 0,
    }
}

fn settings(db: &Connection, project: &str) -> Result<Settings> {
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
        .optional()?
        .unwrap_or_else(|| defaults(project)))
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
    crate::asks::routing_policy::integration::with_authority(|snapshot| {
        let result = (|| -> Result<Value> {
            checked_project(snapshot, project)?;
            let store = open(true)?.expect("create store");
            store.write(|tx| {
                let db = tx.sql();
                let current = settings(db, project)?;
                if current.revision != expected { bail!("revision_conflict") }
                if current.enabled == enabled { return Ok(json!(current)); }
                let revision = expected + 1;
                db.execute("INSERT INTO member_request_settings VALUES(?1,?2,?3) ON CONFLICT(project) DO UPDATE SET enabled=excluded.enabled,revision=excluded.revision",
                    params![project,enabled,revision])?;
                Ok(json!(Settings { enabled, revision }))
            })
        })();
        result.map_err(error)
    })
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
            None => Ok(defaults(project).enabled),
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
            return Ok(view(defaults(project), vec![], None));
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

fn load(db: &Connection, id: &str) -> Result<Request> {
    let row = db
        .query_row("SELECT row FROM member_requests WHERE id=?1", [id], |row| {
            row.get::<_, String>(0)
        })
        .optional()?
        .ok_or_else(|| anyhow::anyhow!("request_not_found"))?;
    Ok(serde_json::from_str(&row)?)
}

fn text(input: &str) -> Result<String> {
    let input = input.trim();
    ensure!(
        !input.is_empty()
            && input.len() <= 3200
            && !input
                .chars()
                .any(|c| c.is_control() && c != '\n' && c != '\t'),
        "invalid_request"
    );
    Ok(input.to_owned())
}

pub fn definition() -> Value {
    json!({"name":TOOL,"description":"Ask your local Project Director for a decision, staffing, or help. A request does not queue a delegation. List your requests or, as current Director, answer, decline, clarify, or offer to coordinate. Continue existing delegation questions in their own thread.",
    "inputSchema":{"type":"object","required":["op"],"additionalProperties":false,"properties":{
        "op":{"type":"string","enum":["submit","list","respond","supplement","withdraw"]},
        "kind":{"type":"string","enum":["decision","staffing","assistance"]},
        "text":{"type":"string","description":"The question, decision or response. Up to 3200 UTF-8 bytes."},
        "linkCurrentDelegation":{"type":"boolean"},"projectId":{"type":"string","description":"List in this project. Defaults to your project or unique Director seat."},
        "state":{"type":"string","enum":["pending","all"]},"cursor":{"type":"string"},
        "requestId":{"type":"string"},"expectedRevision":{"type":"integer","minimum":1},
        "expectedDirectorEpoch":{"type":"integer","minimum":1},
        "decision":{"type":"string","enum":["answer","decline","clarify","coordinate"]},"action_id":{"type":"string"}
    }}})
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
        .map_err(|_| error(anyhow::anyhow!("invalid_request")))?;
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
    let (receipt, changed): (Value,bool) = crate::asks::routing_policy::integration::try_with_authority_for_world(world, |snapshot| {
        store.write(|tx| {
            let db = tx.sql();
            if let Some((old, receipt)) = db.query_row("SELECT digest,receipt FROM member_request_actions WHERE actor=?1 AND action=?2",
                params![actor,action], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()? {
                ensure!(old == digest, "action_id_conflict");
                return Ok((serde_json::from_str(&receipt)?,false));
            }
            let request = apply(db, snapshot, actor, operation, current_delegation, now)?;
            let delivery = if request.revision == 1 { "directorInbox" }
                else if request.response.as_ref().is_some_and(|response|response.revision==request.revision) { "replyQueued" }
                else { "updated" };
            let receipt = json!({"request":request,"registered":true,"deliveryState":delivery});
            db.execute("INSERT INTO member_request_actions VALUES (?1,?2,?3,?4,?5)",
                params![actor,action,request.project_id,digest,serde_json::to_string(&receipt)?])?;
            Ok((receipt,true))
        }).map_err(error)
    })?.ok_or_else(|| AskError::new("project_authority_busy", "Project authority is changing. This is not a refusal. Retry this action."))?;
    if changed {
        if let Some(project) = receipt["request"]["projectId"].as_str() {
            publish(project);
        }
    }
    Ok(receipt)
}

fn apply(
    db: &Connection,
    snapshot: &AgentManagementSnapshot,
    actor: &str,
    op: Operation,
    current_delegation: Option<(&str, &str)>,
    now: DateTime<Utc>,
) -> Result<Request> {
    let at = crate::asks::now_rfc3339(now);
    let request = match op {
        Operation::Submit {
            kind,
            text: brief,
            link_current_delegation,
        } => {
            let project = crate::memory::project_for_session(snapshot, actor)
                .ok_or_else(|| anyhow::anyhow!("project_unavailable"))?;
            checked_project(snapshot, project.as_str())?;
            ensure!(member(snapshot, actor, &project), "forbidden");
            ensure!(settings(db, project.as_str())?.enabled, "requests_disabled");
            let (director, _) =
                seat(snapshot, &project).ok_or_else(|| anyhow::anyhow!("director_unavailable"))?;
            ensure!(director != actor, "forbidden");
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
        Operation::Respond {
            request_id,
            expected_revision,
            expected_director_epoch,
            decision,
            text: response,
        } => {
            let mut request = load(db, &request_id)?;
            let project = checked_project(snapshot, &request.project_id)?;
            let (director, epoch) =
                seat(snapshot, &project).ok_or_else(|| anyhow::anyhow!("director_unavailable"))?;
            ensure!(director == actor, "forbidden");
            ensure!(epoch == expected_director_epoch, "director_changed");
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
                director_epoch: epoch,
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
        Operation::Supplement {
            request_id,
            expected_revision,
            text: more,
        } => {
            let mut request = load(db, &request_id)?;
            ensure!(request.requester_session_id == actor, "forbidden");
            let project = checked_project(snapshot, &request.project_id)?;
            ensure!(member(snapshot, actor, &project), "forbidden");
            change(&mut request, expected_revision, &at)?;
            ensure!(request.supplements.len() < MAX_SUPPLEMENTS, "supplement_limit");
            request.supplements.push(text(&more)?);
            request.state = "pending".into();
            request
        }
        Operation::Withdraw {
            request_id,
            expected_revision,
        } => {
            let mut request = load(db, &request_id)?;
            ensure!(request.requester_session_id == actor, "forbidden");
            change(&mut request, expected_revision, &at)?;
            request.state = "withdrawn".into();
            request
        }
        Operation::List { .. } => unreachable!("list is read separately"),
    };
    db.execute("INSERT INTO member_requests VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(id) DO UPDATE SET state=excluded.state,updated_at=excluded.updated_at,row=excluded.row",
        params![request.request_id,request.project_id,request.requester_session_id,request.state,request.updated_at,serde_json::to_string(&request)?])?;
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
        for table in [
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

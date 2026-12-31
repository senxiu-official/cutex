//! Project-facing views of assistant identities. Never serialize the Assistant record.
use super::{phase1, Assistant, Store, Tier};
use anyhow::Result;
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub(crate) fn bound_sessions() -> Result<std::collections::HashSet<String>> {
    let mut sessions = std::collections::HashSet::new();
    if Store::present()? {
        Store::visit_bound_sessions(&Store::default_root()?, |id| {
            sessions.insert(id);
        })?;
    }
    Ok(sessions)
}

pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_project_contact_requests (
    id TEXT PRIMARY KEY, project TEXT NOT NULL, director TEXT NOT NULL, epoch INTEGER NOT NULL,
    assistant TEXT NOT NULL, action TEXT NOT NULL, kind TEXT NOT NULL, text TEXT NOT NULL,
    reply TEXT, UNIQUE(director,action));
    CREATE INDEX IF NOT EXISTS pa_project_contact_recipient ON pa_project_contact_requests(assistant,reply);";

fn projected(row: &rusqlite::Row<'_>) -> rusqlite::Result<Value> {
    let reply = row.get::<_, Option<String>>(5)?;
    Ok(
        json!({"requestId":row.get::<_,String>(0)?, "projectId":row.get::<_,String>(1)?,
        "directorSessionId":row.get::<_,String>(2)?, "kind":row.get::<_,String>(3)?,
        "text":row.get::<_,String>(4)?, "state":if reply.is_some() {"replied"} else {"received"}, "reply":reply}),
    )
}

pub(super) fn has_action(store:&Store, caller:&str, action:&str) -> Result<bool> {
    Ok(store.connection()?.query_row(
        "SELECT EXISTS(SELECT 1 FROM pa_project_contact_requests WHERE director=?1 AND action=?2)",
        params![caller,action],
        |row| row.get(0),
    )?)
}

pub(super) fn submit(store: &Store, caller: &str, args: &Value) -> Result<Value> {
    let field = |key: &str| {
        args[key]
            .as_str()
            .ok_or_else(|| super::fault("invalid_arguments"))
    };
    let (project, session, action, kind, text) = (
        field("projectId")?,
        field("sessionId")?,
        field("actionId")?,
        field("kind")?,
        field("text")?,
    );
    super::bounded(action, 128)?;
    super::bounded(text, 16000)?;
    super::require(matches!(kind, "request" | "note"), "invalid_kind")?;
    super::host::read_directory(|roster| {
        super::require(
            super::host::seat(roster, project)?.session_id.as_deref() == Some(caller),
            "director_required",
        )
    })?;
    let initial = store
        .for_session(session)
        .map_err(|_| super::fault("assistant_outside_scope"))?;
    let evidence = super::project_rules::HomeWriteScope::read(&initial, project)?;
    let depth = (args["wake"] != false).then(|| super::message_wake::next_depth(caller, session));
    let mut conn = store.connection()?;
    conn.busy_timeout(std::time::Duration::ZERO)?;
    with_seat(|roster| {
        let seat = super::host::seat(roster, project)?;
        let epoch = i64::try_from(seat.epoch)?;
        super::require(
            seat.session_id.as_deref() == Some(caller),
            "director_required",
        )?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row = Store::by_session(&tx, session)?;
        let grant = super::communications::legacy_director_contact_allowed(&tx,&row,project,caller,seat.epoch)?;
        if uses_remote_folders(&row) {
            row.require_active()?;
            super::require(row.grants.tier != Tier::Inbox, "assistant_outside_scope")?;
            evidence
                .as_ref()
                .ok_or_else(|| super::fault("scope_changed"))?
                .authorize(&tx, &row, project)?;
        } else {
            super::require(eligible(&row, project), "assistant_outside_scope")?;
        }
        let id = uuid::Uuid::new_v4().to_string();
        let inserted = tx.execute("INSERT INTO pa_project_contact_requests(id,project,director,epoch,assistant,action,kind,text)
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(director,action) DO NOTHING",
            params![id,project,caller,epoch,session,action,kind,text])?;
        let receipt = tx.query_row("SELECT id,project,director,kind,text,reply FROM pa_project_contact_requests WHERE director=?1 AND action=?2 AND epoch=?3 AND assistant=?4 AND project=?5 AND kind=?6 AND text=?7",
            params![caller,action,epoch,session,project,kind,text], projected).optional()?
            .ok_or_else(||super::fault("idempotency_conflict"))?;
        if inserted == 1 {
            super::message_wake::admit_body(&tx, super::message_wake::Contact {
                assistant: &row.id,
                recipient: session,
                host: &row.config.home_instance_id,
                sender: caller,
                grant: grant.as_deref(),
                local_project: Some(project),
                depth,
            }, &id, chrono::Utc::now().timestamp(), None,
                super::message_body::Content { label: None, text, summary: "", read_tool: "pa_contact_inbox" })?;
        }
        tx.commit()?;
        Ok(receipt)
    })
}

#[derive(Clone)]
struct Binding {
    project: String,
    director: String,
    epoch: i64,
    assistant: String,
}

impl Binding {
    fn from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            project: r.get(0)?,
            director: r.get(1)?,
            epoch: r.get(2)?,
            assistant: r.get(3)?,
        })
    }

    fn current(
        &self,
        conn: &rusqlite::Connection,
        roster: &crate::agent_management::AgentManagementSnapshot,
        evidence: Option<&super::project_rules::HomeWriteScope>,
    ) -> Result<bool> {
        let Ok(seat) = super::host::seat(roster, &self.project) else {
            return Ok(false);
        };
        if seat.session_id.as_ref() != Some(&self.director)
            || i64::try_from(seat.epoch)? != self.epoch
        {
            return Ok(false);
        }
        let row = Store::by_session(conn, &self.assistant)?;
        if uses_remote_folders(&row) {
            return Ok(row.require_active().is_ok()
                && row.grants.tier != Tier::Inbox
                && evidence.is_some_and(|e| e.authorize(conn, &row, &self.project).is_ok()));
        }
        Ok(eligible(&row, &self.project))
    }

    fn evidence(
        &self,
        conn: &rusqlite::Connection,
    ) -> Result<Option<super::project_rules::HomeWriteScope>> {
        super::project_rules::HomeWriteScope::read(
            &Store::by_session(conn, &self.assistant)?,
            &self.project,
        )
    }
}

fn binding(
    conn: &rusqlite::Connection,
    id: &str,
    caller: &str,
    recipient: bool,
) -> Result<Binding> {
    conn.query_row(
        "SELECT project,director,epoch,assistant FROM pa_project_contact_requests WHERE id=?1 AND CASE WHEN ?3 THEN assistant ELSE director END=?2",
        params![id, caller, recipient],
        Binding::from_row,
    )
    .optional()?
    .ok_or_else(|| super::fault("request_not_found"))
}

fn visible(conn: &rusqlite::Connection, b: &Binding) -> Result<bool> {
    let evidence = b.evidence(conn)?;
    super::host::read_directory(|roster| b.current(conn, roster, evidence.as_ref()))
}

pub(super) fn read_receipt(store: &Store, caller: &str, id: &str) -> Result<Value> {
    let conn = store.connection()?;
    let b = binding(&conn, id, caller, false)?;
    let receipt = conn.query_row(
        "SELECT id,project,director,kind,text,reply FROM pa_project_contact_requests WHERE id=?1 AND director=?2",
        params![id, caller],
        projected,
    )?;
    super::require(visible(&conn, &b)?, "request_not_found")?;
    Ok(receipt)
}

pub(crate) fn recent_for(caller: &str) -> Result<Option<Value>> {
    if !Store::present()? {
        return Ok(None);
    }
    let conn = Store::read_only(&Store::default_root()?)?;
    if !conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='pa_project_contact_requests')",[],|r|r.get::<_,bool>(0))? {return Ok(None);}
    let groups=conn.prepare("SELECT project,director,epoch,assistant,COUNT(*) FROM pa_project_contact_requests WHERE assistant=?1 AND reply IS NULL GROUP BY project,director,epoch,assistant")?
        .query_map([caller],|r|Ok((Binding::from_row(r)?,r.get::<_,i64>(4)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    let mut pending = 0;
    for (b, n) in groups {
        if visible(&conn, &b)? {
            pending += n;
        }
    }
    let receipts=conn.prepare("SELECT project,director,epoch,assistant,id,substr(reply,1,400) FROM pa_project_contact_requests WHERE director=?1 AND reply IS NOT NULL ORDER BY rowid DESC LIMIT 5")?
        .query_map([caller],|r|Ok((Binding::from_row(r)?,r.get::<_,String>(4)?,r.get::<_,String>(5)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    let mut replies = Vec::new();
    for (b, id, text) in receipts {
        if visible(&conn, &b)? {
            replies
                .push(json!({"requestId":id,"projectId":b.project,"state":"replied","reply":text}));
        }
    }
    Ok((pending > 0 || !replies.is_empty())
        .then(|| json!({"pendingInbox":pending,"recentReplies":replies})))
}

pub(super) fn inbox(store: &Store, caller: &str, after: i64, limit: i64) -> Result<Value> {
    let mut conn = store.connection()?;
    let assistant = Store::by_session(&conn, caller)?;
    let rows=conn.prepare("SELECT id,project,director,kind,text,reply,rowid FROM pa_project_contact_requests WHERE assistant=?1 AND rowid>?2 AND reply IS NULL ORDER BY rowid LIMIT ?3")?
        .query_map(params![caller,after,limit+1],|r|Ok((r.get::<_,i64>(6)?,projected(r)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    let next = (rows.len() > limit as usize).then(|| rows[limit as usize - 1].0);
    let mut items = Vec::new();
    for (_, item) in rows.into_iter().take(limit as usize) {
        let b = binding(
            &conn,
            item["requestId"].as_str().unwrap_or(""),
            caller,
            true,
        )?;
        if visible(&conn, &b)? {
            items.push(item);
        }
    }
    if !items.is_empty() {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for item in &items {
            super::message_wake::read_message(&tx, &assistant.id, item["requestId"].as_str().unwrap_or(""))?;
        }
        tx.commit()?;
    }
    Ok(json!({"items":items,"nextCursor":next}))
}

pub(super) fn reply(store: &Store, caller: &str, id: &str, reply: &str) -> Result<Value> {
    super::bounded(reply, 16000)?;
    let mut conn = store.connection()?;
    conn.busy_timeout(std::time::Duration::ZERO)?;
    let b = binding(&conn, id, caller, true)?;
    let evidence = b.evidence(&conn)?;
    let depth = super::message_wake::next_depth(caller, &b.director);
    with_seat(|roster| {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        super::require(
            b.current(&tx, roster, evidence.as_ref())?,
            "request_not_found",
        )?;
        let changed = tx.execute(
            "UPDATE pa_project_contact_requests SET reply=?1 WHERE id=?2 AND assistant=?3 AND reply IS NOT ?1",
            params![reply,id,caller],
        )?;
        if changed == 1 {
            let row = Store::by_session(&tx, caller)?;
            super::message_wake::replied(&tx, &row.id, &row.config.home_instance_id, &b.director, id)?;
            let revision = crate::asks::sha256_hex(reply.as_bytes());
            let notice_id = format!("{id}:{revision}");
            let notice = format!("A Personal Assistant replied to project message {id}. Read it using director_contact_receipt.");
            super::message_wake::notice_in(&tx, &notice_id, &b.director, &notice,
                chrono::Utc::now().timestamp(), caller, depth)?;
        }
        tx.commit()?;
        Ok(json!({"requestId":id,"state":"replied"}))
    })
}

fn with_seat<T>(
    f: impl FnOnce(&crate::agent_management::AgentManagementSnapshot) -> Result<T>,
) -> Result<T> {
    let (_guard, roster) = lock_seat()?;
    f(&roster)
}

pub(super) fn lock_seat() -> Result<(crate::platform::lock_accounting::FileGuard, std::sync::Arc<crate::agent_management::AgentManagementSnapshot>)> {
    let directory = crate::agent_management::AgentManagementStore::open_default()?;
    let guard = directory
        .try_lock_delivery_mutations()?
        .ok_or_else(|| super::fault("host_busy"))?;
    let roster = directory.directory_snapshot_shared()?;
    Ok((guard, roster))
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Contact {
    pub project_id: String,
    pub session_id: String,
    pub display_name: String,
    pub host_id: String,
    pub online: Option<bool>,
    pub project_role: phase1::Role,
    pub requestable_actions: Vec<&'static str>,
}

pub(crate) fn eligible(row: &Assistant, project: &str) -> bool {
    row.requestable(project).is_ok() && row.grants.tier != Tier::Inbox
}

fn uses_remote_folders(row: &Assistant) -> bool {
    row.project_rules
        .as_ref()
        .is_some_and(|set| set.uses_remote_folders(&row.config.home_instance_id))
}

pub(crate) fn list(project: &str, state: &crate::asks::store::AskState) -> Result<Vec<Contact>> {
    if !Store::present()? {
        return Ok(Vec::new());
    }
    let conn = Store::read_only(&Store::default_root()?)?;
    let mut query =
        conn.prepare("SELECT body FROM pa_assistants WHERE session IS NOT NULL ORDER BY id")?;
    let mut result = Vec::new();
    let candidates = query
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(query);
    drop(conn);
    for raw in candidates {
        let row: Assistant = serde_json::from_str(&raw)?;
        if row.require_active().is_err() || row.grants.tier == Tier::Inbox {
            continue;
        }
        let role = if uses_remote_folders(&row) {
            let Ok(Some(evidence)) = super::project_rules::HomeWriteScope::read(&row, project)
            else {
                continue;
            };
            let mut db = Store::read_only(&Store::default_root()?)?;
            let tx = db.transaction()?;
            let current = Store::read(&tx, &row.id)?;
            let Ok((role, _)) = evidence.authorize(&tx, &current, project) else {
                continue;
            };
            role
        } else {
            if !eligible(&row, project) {
                continue;
            }
            phase1::role(&row, project)
        };
        let Some(session_id) = row.session_id.clone() else {
            continue;
        };
        result.push(Contact {
            project_id: project.to_owned(),
            online: state.presence.get(&session_id).map(|p| p.online),
            session_id,
            display_name: row.config.name.clone(),
            host_id: crate::peers::pair::host(),
            project_role: role,
            requestable_actions: vec!["sendRequest", "leaveNote"],
        });
    }
    Ok(result)
}

pub(crate) fn for_director(
    roster: &crate::agent_management::AgentManagementSnapshot,
    caller: &str,
    project: Option<&str>,
    state: &crate::asks::store::AskState,
) -> Result<Vec<Contact>> {
    let mut rows = Vec::new();
    for authority in roster
        .projects
        .values()
        .filter(|a| a.authorized_director_session.as_str() == caller)
    {
        let id = authority.project_id.as_str();
        if project.is_some_and(|filter| filter != id) || super::host::seat(roster, id).is_err() {
            continue;
        }
        rows.extend(list(id, state)?);
    }
    Ok(rows)
}

pub(crate) fn lookup(
    caller: &str,
    input: &str,
    scope: Option<&crate::agent_names::NameScope>,
) -> Result<Option<Contact>> {
    if !Store::present()? {
        return Ok(None);
    }
    let project = match scope {
        Some(crate::agent_names::NameScope::Project { project_id }) => Some(project_id.as_str()),
        Some(crate::agent_names::NameScope::Unassigned) => return Ok(None),
        None => None,
    };
    super::host::read_directory(|roster| {
        let rows = for_director(roster, caller, project, &Default::default())?;
        let session = contact_session_id(input);
        let mut matching = rows
            .into_iter()
            .filter(|r| match &session {
                Some(id) => r.session_id == *id,
                None => r.session_id == input || r.display_name.eq_ignore_ascii_case(input),
            });
        let first = matching.next();
        super::require(matching.next().is_none(), "ambiguous_name")?;
        Ok(first)
    })
}

fn contact_session_id(input: &str) -> Option<String> {
    let query = crate::short_ids::query(input);
    if query.kind != Some(crate::short_ids::Kind::Session) || query.suffix_only || !query.valid_hex
    {
        return None;
    }
    let uuid = uuid::Uuid::parse_str(&query.hex).ok()?;
    Some(format!("cutex.{uuid}"))
}

/// The local facts that determine which assistants can compete for this
/// address. Matching precedes any peer calls so unrelated assistants' rules
/// cannot slow a name miss. Keep denied matches as well as eligible ones.
#[derive(Default, PartialEq, Eq)]
struct LookupInputs {
    seats: Vec<(String, u64)>,
    assistants: Vec<Assistant>,
}

fn lookup_inputs(
    conn: Option<&rusqlite::Connection>,
    caller: &str,
    input: &str,
    scope: Option<&crate::agent_names::NameScope>,
) -> Result<LookupInputs> {
    let Some(conn) = conn else {
        return Ok(LookupInputs::default());
    };
    let project = match scope {
        Some(crate::agent_names::NameScope::Project { project_id }) => Some(project_id.as_str()),
        Some(crate::agent_names::NameScope::Unassigned) => return Ok(LookupInputs::default()),
        None => None,
    };
    let mut seats = super::host::read_directory(|roster| {
        Ok(roster
            .projects
            .values()
            .filter(|authority| authority.authorized_director_session.as_str() == caller)
            .filter_map(|authority| {
                let id = authority.project_id.as_str();
                if project.is_some_and(|filter| filter != id) {
                    return None;
                }
                let seat = super::host::seat(roster, id).ok()?;
                Some((id.to_owned(), seat.epoch))
            })
            .collect::<Vec<_>>())
    })?;
    seats.sort_unstable();
    if seats.is_empty() {
        return Ok(LookupInputs::default());
    }
    let session = contact_session_id(input);
    let target = session.as_deref().unwrap_or(input);
    let mut statement = conn.prepare(
        "SELECT body FROM pa_assistants WHERE session IS NOT NULL
         AND (session=?1 OR (?2 AND json_extract(body,'$.config.name')=?1 COLLATE NOCASE)) ORDER BY id",
    )?;
    let rows = statement.query_map(params![target, session.is_none()], |row| {
        row.get::<_, String>(0)
    })?;
    let mut assistants = Vec::new();
    for body in rows {
        let row: Assistant = serde_json::from_str(&body?)?;
        if row.session_id.as_deref() == Some(target)
            || (session.is_none() && row.config.name.eq_ignore_ascii_case(input))
        {
            assistants.push(row);
        }
    }
    Ok(LookupInputs { seats, assistants })
}

fn lookup_connection(reserve: bool) -> Result<Option<rusqlite::Connection>> {
    if !Store::present()? {
        return Ok(None);
    }
    let root = Store::default_root()?;
    let conn = if reserve {
        let conn = rusqlite::Connection::open_with_flags(
            root.join(super::store::DB),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        )?;
        // Some PA edits take only the PA writer. Reserve without waiting, so
        // they cannot slip between validation and the pin or invert locks.
        conn.busy_timeout(std::time::Duration::ZERO)?;
        conn.execute_batch("BEGIN IMMEDIATE")?;
        conn
    } else {
        Store::read_only(&root)?
    };
    Ok(Some(conn))
}

pub(crate) struct LookupEvidence {
    inputs: LookupInputs,
    scopes: BTreeMap<(String, String), super::project_rules::HomeWriteScope>,
    versions: BTreeMap<String, (Option<String>, u64)>,
}

pub(crate) struct VerifiedContact {
    pub contact: Option<Contact>,
    // Drop/rollback releases the local writer after the pin attempt.
    _snapshot: Option<rusqlite::Connection>,
}

impl LookupEvidence {
    /// Peer folder reads happen here, with no roster/session fence and no PA
    /// transaction alive. A failed matching lookup cannot prove uniqueness.
    pub(crate) fn prepare(
        caller: &str,
        input: &str,
        scope: Option<&crate::agent_names::NameScope>,
    ) -> Result<Self> {
        let inputs = lookup_inputs(lookup_connection(false)?.as_ref(), caller, input, scope)?;
        let mut scopes = BTreeMap::new();
        let mut versions = BTreeMap::new();
        for row in inputs.assistants.iter().filter(|row| {
            row.require_active().is_ok()
                && row.grants.tier != Tier::Inbox
                && uses_remote_folders(row)
        }) {
            for (project, _) in &inputs.seats {
                let evidence = super::project_rules::HomeWriteScope::read(row, project)?
                    .ok_or_else(|| super::fault("scope_changed"))?;
                for (peer, version) in evidence.remote_versions() {
                    super::require(
                        versions.get(peer).is_none_or(|other| other == version),
                        "catalog_changed",
                    )?;
                    versions.insert(peer.clone(), version.clone());
                }
                scopes.insert((row.id.clone(), project.clone()), evidence);
            }
        }
        Ok(Self {
            inputs,
            scopes,
            versions,
        })
    }

    /// Recheck local authority, including negative candidates and pairing,
    /// using only local snapshots. The peer evidence is not a delivery grant.
    pub(crate) fn resolve(
        &self,
        caller: &str,
        input: &str,
        scope: Option<&crate::agent_names::NameScope>,
    ) -> Result<VerifiedContact> {
        // An empty candidate set can only validate a miss, which writes no pin.
        let conn = lookup_connection(!self.inputs.assistants.is_empty())?;
        let current = lookup_inputs(conn.as_ref(), caller, input, scope)?;
        super::require(current == self.inputs, "scope_changed")?;
        if !self.versions.is_empty() {
            // snapshot() is a local atomic-file read, without the peers writer lock.
            let peers = crate::peers::store::Store::open()?.snapshot()?;
            for (id, (epoch, _)) in &self.versions {
                super::require(
                    peers.peers.get(id).is_some_and(|peer| {
                        crate::peers::pa_scope::owner_pair_enabled(&peers, peer)
                            && peer.owner_pair_epoch.as_ref() == epoch.as_ref()
                    }),
                    "scope_changed",
                )?;
            }
        }
        let mut matching = None;
        for row in current
            .assistants
            .iter()
            .filter(|row| row.require_active().is_ok() && row.grants.tier != Tier::Inbox)
        {
            for (project, _) in &current.seats {
                let role = if let Some(evidence) =
                    self.scopes.get(&(row.id.clone(), project.clone()))
                {
                    let conn = conn.as_ref().ok_or_else(|| super::fault("scope_changed"))?;
                    match evidence.authorize(conn, row, project) {
                        Ok((role, _)) => role,
                        Err(error)
                            if error.downcast_ref::<super::Fault>().is_some_and(|fault| {
                                matches!(fault.0, "project_outside_scope" | "project_observe_only")
                            }) =>
                        {
                            continue
                        }
                        Err(error) => return Err(error),
                    }
                } else if eligible(row, project) {
                    phase1::role(row, project)
                } else {
                    continue;
                };
                super::require(matching.is_none(), "ambiguous_name")?;
                matching = Some(Contact {
                    project_id: project.clone(),
                    session_id: row
                        .session_id
                        .clone()
                        .ok_or_else(|| super::fault("scope_changed"))?,
                    display_name: row.config.name.clone(),
                    host_id: crate::peers::pair::host(),
                    online: None,
                    project_role: role,
                    requestable_actions: vec!["sendRequest", "leaveNote"],
                });
            }
        }
        Ok(VerifiedContact {
            contact: matching,
            _snapshot: conn,
        })
    }
}

#[cfg(test)]
#[path = "project_contact_preflight_test.rs"]
pub(crate) mod preflight_fixture;

//! Durable owner HTTP admission. The journal linearizes request vs settle.
//! AskStore remains the sole authority for committed effects and receipts.
//! No journal transaction spans authority, AskStore or the owner input writer.
use super::*;
use crate::management::{client_tokens::ClientTokenStore, users::UserStore};
use crate::platform::file_stamp::proof::Proof;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use std::{
    cell::RefCell,
    path::{Path, PathBuf},
    sync::{mpsc, LazyLock, Mutex},
    time::{Duration, Instant},
};

const FILE: &str = "owner-controls.sqlite3";
const ADMIT_SECONDS: i64 = 30;
const FAST: Duration = Duration::from_millis(100);
// Leave room for serializing the response within the owner request budget.
const LEGACY: Duration = Duration::from_millis(225);

pub(super) fn negotiated(request: &SimpleHttpRequest) -> bool {
    request
        .headers
        .get("x-cutex-control-pending")
        .is_some_and(|v| v == "1")
}

type Outcome = Result<Value, AskError>;

fn path() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?
        .join("management-v2")
        .join(FILE))
}

// Startup failure must not turn into a fresh, empty action namespace.
// Fence this instance until a successful recovery, even if the bad file
// subsequently disappears. Other Management routes do not use this path.
static OFFLINE: Mutex<Option<PathBuf>> = Mutex::new(None);

fn available() -> anyhow::Result<PathBuf> {
    let file = path()?;
    anyhow::ensure!(
        OFFLINE.lock().unwrap_or_else(|e| e.into_inner()).as_ref() != Some(&file),
        "owner control journal recovery failed"
    );
    Ok(file)
}

pub fn start() {
    let result = recover();
    if let Ok(file) = path() {
        let mut offline = OFFLINE.lock().unwrap_or_else(|e| e.into_inner());
        if result.is_err() {
            *offline = Some(file);
        } else if offline.as_ref() == Some(&file) {
            *offline = None;
        }
    }
    if let Err(error) = result {
        eprintln!("owner delegation controls unavailable until journal recovery: {error:#}");
    }
}

fn open(file: &Path) -> anyhow::Result<Connection> {
    let parent = file.parent().expect("journal parent");
    let create = !file.try_exists()?;
    if create {
        crate::management::client_tokens::ensure_private_dir(parent)?;
    }
    let db = Connection::open_with_flags(
        file,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    #[cfg(unix)]
    if create {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o600))?;
    }
    db.busy_timeout(Duration::from_millis(75))?;
    db.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS owner_controls(
          seq INTEGER PRIMARY KEY, action_id TEXT UNIQUE NOT NULL, operation TEXT NOT NULL,
          digest TEXT NOT NULL, state TEXT NOT NULL, path TEXT, body TEXT, device TEXT,
          error TEXT, selection TEXT, pid INTEGER, started INTEGER, grant_key TEXT, done_at INTEGER, legacy_writes INTEGER, admit_until INTEGER);
        CREATE INDEX IF NOT EXISTS owner_controls_open ON owner_controls(state,seq);
        CREATE INDEX IF NOT EXISTS owner_controls_lane ON owner_controls(state,(operation='delegation.stop'),seq);",
    )?;
    // An earlier journal can be opened by two drainers during upgrade.
    for (column, sql) in [
        // An existing unclaimed row has no reliable creation time. Never
        // renew it on startup. A live worker must settle its own claim.
        (
            "admit_until",
            "ALTER TABLE owner_controls ADD COLUMN admit_until INTEGER",
        ),
        (
            "legacy_writes",
            "ALTER TABLE owner_controls ADD COLUMN legacy_writes INTEGER",
        ),
        (
            "grant_key",
            "ALTER TABLE owner_controls ADD COLUMN grant_key TEXT",
        ),
        (
            "done_at",
            "ALTER TABLE owner_controls ADD COLUMN done_at INTEGER",
        ),
    ] {
        if !db.column_exists(None, "owner_controls", column)? {
            if let Err(error) = db.execute_batch(sql) {
                if !db.column_exists(None, "owner_controls", column)? {
                    return Err(error.into());
                }
            }
        }
    }
    db.execute_batch(
        "CREATE INDEX IF NOT EXISTS owner_controls_grant
        ON owner_controls(grant_key,seq) WHERE grant_key IS NOT NULL;",
    )?;
    Ok(db)
}

pub(crate) fn rollback_blockers_at(home: &Path) -> anyhow::Result<i64> {
    let file = home.join("runtime/management-v2").join(FILE);
    if !file.try_exists()? {
        return Ok(0);
    }
    let db = Connection::open_with_flags(
        file,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    Ok(db.query_row(
        "SELECT COUNT(*) FROM owner_controls WHERE state NOT IN ('done','failed')",
        [],
        |r| r.get(0),
    )?)
}

struct Entry {
    action: String,
    operation: String,
    digest: String,
    state: String,
    error: Option<String>,
    selection: Option<String>,
}

fn entry(db: &Connection, action: &str) -> rusqlite::Result<Option<Entry>> {
    db.query_row(
        "SELECT operation,digest,state,error,selection FROM owner_controls WHERE action_id=?1",
        [action],
        |r| {
            Ok(Entry {
                action: action.into(),
                operation: r.get(0)?,
                digest: r.get(1)?,
                state: r.get(2)?,
                error: r.get(3)?,
                selection: r.get(4)?,
            })
        },
    )
    .optional()
}

impl Entry {
    fn status(&self, status: &str) -> Value {
        let mut out = json!({"schema":operations::SCHEMA, "actionId":self.action,
            "operation":self.operation,"status":status,"outcomeUnknown":status=="unknown",
            "result":null});
        if status == "pending" {
            out["accepted"] = json!(true);
            out["retryAfterMs"] = json!(500);
            out["lookupPath"] = json!(format!("/v2/delegation-operations/{}", self.action));
        }
        if let Some(code) = &self.error {
            out["error"] = json!({"code":code});
        }
        out
    }

    fn read(&self) -> anyhow::Result<Value> {
        match self.state.as_str() {
            "received" | "executing" | "settling" => Ok(self.status("pending")),
            "failed" => Ok(self.status("failed")),
            _ => {
                let mut found = original(&self.action)?;
                if found["status"] != "found" {
                    return Ok(self.status("unknown"));
                }
                if let Some(selection) = &self.selection {
                    found["result"]["agendaSelection"] = serde_json::from_str(selection)?;
                }
                Ok(found)
            }
        }
    }

    fn reply(&self) -> Outcome {
        let status = self.read().map_err(unavailable)?;
        match status["status"].as_str() {
            Some("found")
                if status["result"]["receipt"]["operation"] == self.operation
                    && status["result"]["receipt"]["requestDigest"] == self.digest
                    && status["result"]["settled"] != true =>
            {
                Ok(status["result"].clone())
            }
            Some("found") => Err(conflict()),
            Some("pending") => Err(AskError::new(
                "control_pending",
                "Control accepted. Check the original actionId before issuing another action.",
            )
            .with(status)),
            Some("failed") => {
                Err(AskError::new("control_failed", "Owner control was declined").with(status))
            }
            _ => {
                Err(AskError::new("outcome_unknown", "Inspect the original actionId").with(status))
            }
        }
    }
}

fn original(action: &str) -> anyhow::Result<Value> {
    AskStore::open_default()?.owner_control_receipt(action)
}

pub(super) fn lookup(action: &str) -> anyhow::Result<Option<Value>> {
    let file = available()?;
    if !file.try_exists()? {
        return Ok(None);
    }
    entry(&open(&file)?, action)?.map(|e| e.read()).transpose()
}

// The original GET vocabulary has no pending/failed variants. Never
// report an accepted action as absent. project-actions separately exposes
// the existing running/none states and keeps its settle fence.
pub(super) fn http_lookup(action: &str, async_receipts: bool) -> anyhow::Result<Option<Value>> {
    let Some(status) = lookup(action)? else {
        return Ok(None);
    };
    if async_receipts || status["status"] == "found" {
        return Ok(Some(status));
    }
    let state = if status["status"] == "failed" {
        "notFound"
    } else {
        "unknown"
    };
    Ok(Some(
        json!({"schema":operations::SCHEMA,"actionId":action,"status":state,
        "outcomeUnknown":true,"result":null}),
    ))
}

fn conflict() -> AskError {
    AskError::new(
        "idempotency_conflict",
        "actionId belongs to a different request",
    )
}

// A pre-upgrade receipt can belong to another operation, a previous
// digest or a settled-none fence. Never let a failed first dispatch hide it.
fn record_existing(
    db: &Connection,
    action: &str,
    expected: &str,
    found: &Value,
) -> anyhow::Result<bool> {
    if found["status"] != "found" {
        return Ok(false);
    }
    let receipt = &found["result"]["receipt"];
    let digest = if found["result"]["settled"] == true {
        ""
    } else {
        receipt["requestDigest"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("missing receipt digest"))?
    };
    let operation = receipt["operation"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing receipt operation"))?;
    db.execute(
        "UPDATE owner_controls SET state='done',operation=?2,digest=?3,path=NULL,body=NULL,
        device=NULL,pid=NULL,started=NULL,error=NULL,done_at=unixepoch(),
        grant_key=CASE WHEN digest=?3 AND operation=?2 THEN grant_key END WHERE action_id=?1 AND state=?4",
        params![action, operation, digest, expected],
    )?;
    Ok(true)
}

/// The winner of the unique insert owns the id. A settle may finish another
/// settle after a crash, but may never mint a tombstone over accepted work.
pub(in crate::management::v2) fn project_lookup(
    action: &str,
    operation: &str,
    settle: bool,
) -> anyhow::Result<Outcome> {
    if !settle {
        return Ok(Ok(match lookup(action)? {
            Some(v) => v,
            None => original(action)?,
        }));
    }
    let db = open(&available()?)?;
    db.execute(
        "INSERT INTO owner_controls(action_id,operation,digest,state) VALUES(?1,?2,'','settling')
        ON CONFLICT(action_id) DO NOTHING",
        params![action, operation],
    )?;
    let row = entry(&db, action)?.ok_or_else(|| anyhow::anyhow!("missing control settlement"))?;
    if !matches!(row.state.as_str(), "settling" | "failed") {
        return Ok(Ok(row.read()?));
    }
    if row.operation != operation {
        return Ok(Err(AskError::new(
            "action_kind_mismatch",
            "control kind differs",
        )));
    }
    let result = AskStore::open_default()?.with_records(&[], |s| {
        operations::settle_none(s, "owner", operation, action, Utc::now())
    })?;
    if let Ok(found) = &result {
        if !record_existing(&db, action, &row.state, found)? {
            db.execute(
                "UPDATE owner_controls SET state='unknown' WHERE action_id=?1 AND state=?2",
                params![action, row.state],
            )?;
        }
    } else {
        db.execute(
            "DELETE FROM owner_controls WHERE action_id=?1 AND state='settling'",
            [action],
        )?;
    }
    Ok(result)
}

fn identity(
    request: &SimpleHttpRequest,
    route: &Route,
    body: &Value,
) -> Result<(&'static str, String), AskError> {
    if request.path.contains('?') {
        return Err(invalid("unexpected owner control query"));
    }
    let operation = match (route, request.method.as_str()) {
        (Route::Stop(id), "POST") => {
            let stop: StopInput = parse(body)?;
            let digest = crate::approvals::request_digest(&json!({"id":id,"cascade":stop.cascade,
                "stopJobs":stop.stop_jobs,"expectedRevision":stop.expected_revision}));
            return Ok(("delegation.stop", digest));
        }
        (Route::Policy(_), "PUT") => {
            parse::<routing::UpdatePolicyRequest>(body)?;
            "policy.update"
        }
        (Route::Grants(_), "POST") => {
            parse::<routing::CreateGrantRequest>(body)?;
            "grant.create"
        }
        (Route::Revoke(_), "POST") => {
            parse::<routing::RevokeGrantRequest>(body)?;
            "grant.revoke"
        }
        (Route::Pause(_), "POST") => {
            parse::<control::PauseRequest>(body)?;
            "project.pause"
        }
        (Route::Resume(_), "POST") => {
            parse::<control::ResumeRequest>(body)?;
            "project.resume"
        }
        (Route::ResumeContinuation(_), "POST") => {
            parse::<crate::asks::continuation::approval::OwnerDecision>(body)?;
            "continuation.resume"
        }
        (Route::Decision(_), "POST") => {
            let mut input = body.clone();
            if let Some(fields) = input.as_object_mut() {
                if let Some(selector) = fields.remove("agenda") {
                    if !selector.is_string()
                        || fields
                            .remove("expectedBindingRevision")
                            .is_some_and(|v| v.as_i64().is_none_or(|n| n < 0))
                    {
                        return Err(invalid("invalid agenda selection"));
                    }
                }
            }
            parse::<routing::DecideRoutingRequest>(&input)?;
            "approval.decide"
        }
        _ => return Err(invalid("unsupported method")),
    };
    Ok((
        operation,
        crate::approvals::request_digest(
            &json!({"operation":operation,"path":request.path,"body":body}),
        ),
    ))
}

struct Access(Vec<Proof>);

thread_local! {
    static ACCESS: RefCell<Option<Access>> = const { RefCell::new(None) };
}

pub(crate) fn dispatching() -> bool {
    ACCESS.with(|a| a.borrow().is_some())
}

fn retry() -> AskError {
    AskError::new("control_retry", "authority snapshot changed").with(json!({"deviceChanged": true}))
}

// Called inside the Ask writer. Only inspect the already armed queues
// with a zero timeout. Never reopen a path or drain a notification here.
pub(crate) fn check_device() -> Result<(), AskError> {
    ACCESS.with(|slot| {
        if let Some(Access(proofs)) = &*slot.borrow() {
            for proof in proofs {
                if !proof.current() {
                    return Err(retry());
                }
            }
        }
        Ok(())
    })
}

fn prepare_access(device: Option<&str>) -> Result<Access, AskError> {
    let mut proofs = Vec::new();
    if let Some(id) = device {
        let revoked = || AskError::new("unauthorized", "Owner device access was revoked");
        let tokens = ClientTokenStore::open_default().map_err(unavailable)?;
        let users = UserStore::beside(&tokens);
        // Cover both uncached reads and all subsequent writer waits. A
        // changed proof discards the draft and requires fresh authorization.
        for file in [tokens.tokens_path(), users.path()] {
            match Proof::before_read(&file) {
                Ok(proof) => proofs.push(proof),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(revoked()),
                Err(e) => return Err(unavailable(e)),
            }
        }
        if !tokens.active_full_device(id).map_err(unavailable)?
            || !users.owner_binding_on_disk(id).map_err(unavailable)?
        {
            return Err(revoked());
        }
    }
    Ok(Access(proofs))
}

fn authorized(device: Option<&str>, run: impl FnOnce() -> Outcome) -> Outcome {
    with_access(prepare_access(device)?, run)
}

// Only an unstarted job can report a definite failure on a storage error.
// Keep replay/result reads and failures after dispatch on their original paths.
fn authorized_job(device: Option<&str>, body: Value, run: impl Fn(Value) -> Outcome) -> Outcome {
    let attempt = |body| {
        let access = prepare_access(device).map_err(|error| {
            if error.code == "persistence_unavailable" {
                AskError::new("device_check_unavailable", "Owner device verification unavailable")
            } else {
                error
            }
        })?;
        with_access(access, || run(body))
    };
    if cfg!(windows) && device.is_some() {
        with_directory_retry(body, attempt)
    } else {
        attempt(body)
    }
}

// Windows reports even a sibling usage update. Re-arm once outside all
// writers, only on a discarded device draft, never on uncertain effects.
fn with_directory_retry(body: Value, attempt: impl Fn(Value) -> Outcome) -> Outcome {
    let result = attempt(body.clone());
    if matches!(&result, Err(e) if e.code == "control_retry"
        && e.extra["deviceChanged"] == true && disposition(&result) == Disposition::Retry)
    {
        return attempt(body);
    }
    result
}

fn with_access(access: Access, run: impl FnOnce() -> Outcome) -> Outcome {
    struct Restore(Option<Access>);
    impl Drop for Restore {
        fn drop(&mut self) {
            ACCESS.with(|slot| slot.replace(self.0.take()));
        }
    }
    let _restore = Restore(ACCESS.with(|slot| slot.replace(Some(access))));
    check_device()?;
    let _owner = crate::management::users::authenticated_owner_request(true);
    run()
}

// The old desktop can issue a second id after a 409. This key is only
// a duplicate guard. Never treat it as the business id or return another
// action as the result of this one. Keep all grant semantics except the id.
const REPEAT_WINDOW: i64 = 120;
fn grant_key(
    route: &Route,
    body: &Value,
    device: Option<&str>,
) -> Result<Option<String>, AskError> {
    let Route::Grants(project) = route else {
        return Ok(None);
    };
    let mut grant: routing::CreateGrantRequest = parse(body)?;
    grant.action_id.clear();
    grant.target_refs.sort();
    Ok(Some(crate::approvals::request_digest(&json!({
        "principal":"owner","device":device,"project":project,"grant":grant
    }))))
}

// NULL means an older journal or a negotiated call, never proof of
// synchronous delivery. Each legacy grant request takes one ticket before
// waiting. Only writing its own successful response releases that ticket.
// A timeout, crash or failed write leaves the protection in place, even
// if another same-id request later succeeds.
pub(super) fn legacy_grant_written(value: &Value) -> anyhow::Result<()> {
    let receipt = &value["receipt"];
    let (Some(id), Some(digest)) = (
        receipt["actionId"].as_str(),
        receipt["requestDigest"].as_str(),
    ) else {
        return Ok(());
    };
    if receipt["operation"] != "grant.create"
        || receipt["effectState"] != "committed"
        || receipt["outcomeUnknown"] != false
        || !value["grant"]["id"].is_string()
    {
        return Ok(());
    }
    open(&available()?)?.execute(
        "UPDATE owner_controls SET legacy_writes=legacy_writes-1
         WHERE action_id=?1 AND digest=?2 AND operation='grant.create' AND state='done' AND legacy_writes>0",
        params![id,digest])?;
    Ok(())
}

// Only a matching, committed receipt and its actual grant can justify
// admitting a new legacy id. A spent/revoked/expired grant cannot confer
// another use, even when its original HTTP reply was lost. An active grant
// still requires every legacy write to have completed successfully.
struct PriorGrant {
    id: String,
    terminal: bool,
}

fn confirmed_grant(db: &Connection, key: &str, action: &str) -> anyhow::Result<Option<PriorGrant>> {
    let prior = db
        .query_row(
            "SELECT action_id,digest,state FROM owner_controls WHERE grant_key=?1
         AND state<>'failed' ORDER BY seq DESC LIMIT 1",
            [key],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            },
        )
        .optional()?;
    let Some((id, digest, state)) = prior else {
        return Ok(None);
    };
    if state != "done" || id == action {
        return Ok(None);
    }
    let terminal = AskStore::open_default()?.project_snapshot(|s| {
        let found = operations::lookup(s, "owner", &id);
        let receipt = &found["result"]["receipt"];
        if found["status"] != "found"
            || receipt["actionId"] != id
            || receipt["requestDigest"] != digest
            || receipt["operation"] != "grant.create"
            || receipt["effectState"] != "committed"
            || receipt["status"] != "completed"
            || receipt["outcomeUnknown"] != false
        {
            return None;
        }
        let grant_id = found["result"]["grant"]["id"].as_str()?;
        let grant = s.routing.grants.get(grant_id)?;
        if grant.id != grant_id || grant.max_uses != 1 || grant.used_count > 1 {
            return None;
        }
        let spent = grant.used_count == grant.max_uses
            && grant.consumption.as_ref().is_some_and(|used| {
                used.grant_id == grant.id && used.requester_ref == grant.requester_ref
            });
        Some(
            spent
                || grant.revoked_at.is_some()
                || grant.root_closed_at.is_some()
                || grant.expires_at.is_some_and(|at| at <= Utc::now()),
        )
    })?;
    Ok(terminal.map(|terminal| PriorGrant { id, terminal }))
}

fn register(
    db: &Connection,
    request: &SimpleHttpRequest,
    route: &Route,
    body: &Value,
    device: Option<&str>,
    action: &str,
    operation: &str,
    digest: &str,
) -> Result<Entry, AskError> {
    let key = grant_key(route, body, device)?;
    let legacy = key.is_some() && !negotiated(request);
    let confirmed = match key.as_deref() {
        Some(key) if legacy => confirmed_grant(db, key, action).unwrap_or_default(),
        _ => None,
    };
    let repeat = request
        .headers
        .get("x-cutex-repeat-grant")
        .map(String::as_str)
        .unwrap_or_default();
    // One SQLite statement serializes the same-id fence, the semantic guard
    // and admission. A deliberate repeat can only name the last DONE grant.
    db.execute(
        "INSERT INTO owner_controls(action_id,operation,digest,state,path,body,device,grant_key,legacy_writes,admit_until)
         SELECT ?1,?2,?3,'received',?4,?5,?6,?7,CASE WHEN ?10 THEN 1 END,unixepoch()+?13
         WHERE ?7 IS NULL OR EXISTS(SELECT 1 FROM owner_controls WHERE action_id=?1) OR NOT EXISTS(
            SELECT 1 FROM (SELECT action_id,state,done_at,legacy_writes FROM owner_controls WHERE grant_key=?7
                AND state<>'failed' ORDER BY seq DESC LIMIT 1)
            WHERE state<>'done' OR (action_id<>?8 AND (?10 OR done_at IS NULL OR done_at>unixepoch()-?9)
               AND (action_id IS NOT ?11 OR (legacy_writes IS NOT 0 AND NOT ?12))))
         ON CONFLICT(action_id) DO UPDATE SET legacy_writes=legacy_writes+1
         WHERE ?10 AND digest=?3 AND operation=?2 AND legacy_writes IS NOT NULL",
        params![
            action,
            operation,
            digest,
            request.path,
            body.to_string(),
            device,
            key,
            repeat,
            REPEAT_WINDOW,
            legacy,
            confirmed.as_ref().map(|prior|prior.id.as_str()),
            confirmed.as_ref().is_some_and(|prior|prior.terminal),
            ADMIT_SECONDS
        ],
    )
    .map_err(unavailable)?;
    if let Some(row) = entry(db, action).map_err(unavailable)? {
        if row.digest != digest || row.operation != operation {
            return Err(conflict());
        }
        return Ok(row);
    }
    let prior=db.query_row(
        "SELECT action_id,state,done_at FROM owner_controls WHERE grant_key=?1 AND state<>'failed'
         ORDER BY seq DESC LIMIT 1", [key], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<i64>>(2)?))
    ).optional().map_err(unavailable)?;
    let Some((id, state, done_at)) = prior else {
        return Err(AskError::new(
            "control_duplicate",
            "Refresh the grant list before submitting again",
        ));
    };
    // The lookup key includes the originating owner device. Re-read both
    // scope and binding after the database wait before revealing that id.
    if !crate::management::users::caller_is_owner()
        || crate::management::listeners::current_client_token()
            .as_ref()
            .map(|t| t.token_id.as_str())
            != device
    {
        return Err(AskError::new("unauthorized", "Full owner access required"));
    }
    let status = match state.as_str() {
        "done" => "found",
        "unknown" => "unknown",
        _ => "pending",
    };
    let details = authorized(device, || {
        Ok(json!({
            "actionId":id,"operation":"grant.create","status":status,
            "lookupPath":format!("/v2/delegation-operations/{id}"),
            "outcomeUnknown":status=="unknown",
            "repeatAfterUnix":done_at.map(|at|at.saturating_add(REPEAT_WINDOW))
        }))
    })?;
    Err(AskError::new(
        "control_duplicate",
        "Matching grant already submitted. Check the original action before granting again.",
    )
    .with(details))
}

fn uncertain(action: &str) -> AskError {
    AskError::new(
        "outcome_unknown",
        "Inspect the original action before issuing another request",
    )
    .with(json!({"actionId":action,"outcomeUnknown":true,
            "lookupPath":format!("/v2/delegation-operations/{action}")}))
}

pub(super) fn submit(request: &SimpleHttpRequest, route: &Route, body: Value) -> Outcome {
    let start = Instant::now();
    let action = body["actionId"]
        .as_str()
        .filter(|a| super::super::project_action_receipts::valid_id(a))
        .ok_or_else(|| invalid("invalid actionId"))?;
    let (operation, digest) = identity(request, route, &body)?;
    let token = crate::management::listeners::current_client_token();
    if let Some(t) = &token {
        if !t.scope.is_full() || !t.principal.is_owner() || !t.try_valid_uncached()
            .map_err(|_| AskError::new("device_check_unavailable", "Owner device verification unavailable"))?
        {
            return Err(AskError::new("unauthorized", "Full owner access required"));
        }
    }
    let file = available().map_err(unavailable)?;
    let db = open(&file).map_err(unavailable)?;
    let device = token.as_ref().map(|t| t.token_id.as_str());
    let async_receipts = negotiated(request);
    let row = match register(
        &db, request, route, &body, device, action, operation, &digest,
    ) {
        Ok(row) => row,
        Err(error) if error.code == "control_duplicate" && !async_receipts => {
            return Err(match error.extra["actionId"].as_str() {
                Some(id) => uncertain(id),
                None => unavailable("Unable to verify matching grant"),
            })
        }
        Err(error) => return Err(error),
    };
    let budget = if async_receipts { FAST } else { LEGACY };
    if row.state == "received" {
        let (tx, rx) = mpsc::sync_channel(1);
        if let Err(e) = wake(
            &file,
            operation == "delegation.stop",
            Some((action.to_owned(), tx)),
        ) {
            eprintln!("owner control worker could not start: {e:#}");
        } else if let Ok(outcome) = rx.recv_timeout(budget.saturating_sub(start.elapsed())) {
            return outcome;
        }
    }
    if async_receipts || !matches!(row.state.as_str(), "received" | "executing" | "settling") {
        return row.reply();
    }
    // Only one sender per id. Same-id joiners, cross-process workers and
    // late completions use the durable result, without holding a write turn.
    loop {
        let current = entry(&db, action)
            .map_err(unavailable)?
            .ok_or_else(|| uncertain(action))?;
        if current.digest != digest || current.operation != operation {
            return Err(conflict());
        }
        if !matches!(
            current.state.as_str(),
            "received" | "executing" | "settling"
        ) {
            return authorized(device, || current.reply());
        }
        let left = budget.saturating_sub(start.elapsed());
        if left.is_zero() {
            return Err(uncertain(action));
        }
        std::thread::sleep(left.min(Duration::from_millis(15)));
    }
}

mod workers;
use workers::{Lane, Registry};

static WORKERS: LazyLock<Registry<Outcome>> = LazyLock::new(Registry::new);

fn wake(
    file: &Path,
    stop: bool,
    waiter: Option<(String, mpsc::SyncSender<Outcome>)>,
) -> anyhow::Result<()> {
    WORKERS.wake((file.to_owned(), stop), waiter, |lane| {
        std::thread::Builder::new()
            .name(
                if lane.1 {
                    "owner-stop"
                } else {
                    "owner-controls"
                }
                .into(),
            )
            .spawn(move || drain(lane))
            .map(drop)
    })?;
    Ok(())
}

thread_local! {
    static ADMISSION_END: std::cell::Cell<Option<i64>> = const { std::cell::Cell::new(None) };
}

fn expired(until: i64) -> bool {
    let now = Utc::now().timestamp();
    // A clock jump backwards cannot buy another admission window.
    until <= now || until > now.saturating_add(ADMIT_SECONDS)
}

// The write may have waited on authority or an Ask writer since dispatch.
// Check before entering the speculative mutation, never after an effect.
pub(crate) fn check_admission() -> Result<(), AskError> {
    if ADMISSION_END.get().is_some_and(expired) {
        return Err(AskError::new(
            crate::asks::pause_admission::ADMISSION_BUSY_CODE,
            "Owner control admission expired before execution",
        )
        .with(json!({"admissionExpired":true})));
    }
    Ok(())
}

struct Job {
    seq: i64,
    admit_until: i64,
    action: String,
    operation: String,
    digest: String,
    path: String,
    body: String,
    device: Option<String>,
}

impl Job {
    fn run(&self) -> Outcome {
        struct Restore(Option<i64>);
        impl Drop for Restore {
            fn drop(&mut self) {
                ADMISSION_END.set(self.0);
            }
        }
        let _guard = Restore(ADMISSION_END.replace(Some(self.admit_until)));
        check_admission()?;
        self.dispatch()
    }

    fn dispatch(&self) -> Outcome {
        let route = parse_path(&self.path).ok_or_else(|| invalid("invalid control path"))?;
        let request = SimpleHttpRequest {
            method: if self.operation == "policy.update" {
                "PUT"
            } else {
                "POST"
            }
            .into(),
            path: self.path.clone(),
            body: self.body.as_bytes().to_vec(),
            headers: Default::default(),
        };
        let body: Value = serde_json::from_str(&self.body).map_err(unavailable)?;
        let (operation, digest) = identity(&request, &route, &body)?;
        if operation != self.operation || digest != self.digest || body["actionId"] != self.action {
            return Err(conflict());
        }
        authorized_job(self.device.as_deref(), body, |body| {
            execute(&request, &route, body, &mut None)
        })
    }
}

#[cfg(test)]
fn claim(db: &Connection) -> rusqlite::Result<Option<Job>> {
    match claim_lane(db, true, 0)? {
        Some(j) => Ok(Some(j)),
        None => claim_lane(db, false, 0),
    }
}

fn claim_lane(db: &Connection, stop: bool, after: i64) -> rusqlite::Result<Option<Job>> {
    db.query_row(
        "UPDATE owner_controls SET state='executing',pid=?1,started=?2
        WHERE seq=(SELECT seq FROM owner_controls WHERE state='received'
            AND (operation='delegation.stop')=?3 AND seq>?4 ORDER BY seq LIMIT 1)
        AND state='received' RETURNING action_id,operation,digest,path,body,device,seq,COALESCE(admit_until,0)",
        params![std::process::id(), *STARTED, stop, after],
        |r| {
            Ok(Job {
                seq: r.get(6)?,
                admit_until:r.get(7)?,
                action: r.get(0)?,
                operation: r.get(1)?,
                digest: r.get(2)?,
                path: r.get(3)?,
                body: r.get(4)?,
                device: r.get(5)?,
            })
        },
    )
    .optional()
}

static STARTED: LazyLock<Option<i64>> = LazyLock::new(|| start_time(std::process::id()));
fn start_time(pid: u32) -> Option<i64> {
    crate::platform::process::process_started_at(pid)
        .ok()
        .map(|time| time.timestamp_millis())
}

// AskError is the precondition/no-write result of a disposable draft.
// Persistence failures are deliberately ambiguous even when an outer layer
// added a retry hint. Neither the fast HTTP path nor the worker can replay one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Disposition {
    Done,
    Retry,
    Failed,
    Unknown,
}

fn disposition(answer: &Outcome) -> Disposition {
    match answer {
        Ok(_) => Disposition::Done,
        Err(e)
            if matches!(
                e.code,
                "outcome_unknown" | "persistence_unavailable" | "idempotency_conflict"
            ) || e.extra["outcomeUnknown"] == true =>
        {
            Disposition::Unknown
        }
        Err(e)
            if matches!(
                e.code,
                "control_retry" | crate::asks::pause_admission::ADMISSION_BUSY_CODE
            ) || e.extra["retryable"] == true =>
        {
            Disposition::Retry
        }
        Err(_) => Disposition::Failed,
    }
}

// True means the discarded attempt has actually been requeued. Never
// re-enter the mutation while retrying a journal update or lookup.
fn complete(db: &Connection, job: &Job, answer: &Outcome) -> anyhow::Result<bool> {
    let retryable = disposition(answer) == Disposition::Retry;
    if retryable
        && !expired(job.admit_until)
        && !answer
            .as_ref()
            .is_err_and(|e| e.extra["admissionExpired"] == true)
        && db.execute(
            "UPDATE owner_controls SET state='received',pid=NULL,started=NULL
             WHERE action_id=?1 AND state='executing' AND admit_until>unixepoch()",
            [&job.action],
        )? == 1
    {
        return Ok(true);
    }
    let mut absent = false;
    if answer.is_err() {
        if let Ok(found) = original(&job.action) {
            if record_existing(db, &job.action, "executing", &found)? {
                return Ok(false);
            }
            absent = found["status"] == "notFound";
        }
    }
    let (state, error, selection) = match answer {
        Ok(result) => (
            "done",
            None,
            result.get("agendaSelection").map(Value::to_string),
        ),
        // A deadline is never evidence that a claim in another process
        // failed. Only this worker's pre-effect refusal plus a verified miss
        // can retire it as not executed. A missing proof remains unknown.
        Err(_) if retryable && absent => (
            "failed",
            Some(crate::asks::pause_admission::ADMISSION_BUSY_CODE),
            None,
        ),
        Err(_) if retryable => ("unknown", Some("outcome_unknown"), None),
        Err(e) if disposition(answer) == Disposition::Unknown => ("unknown", Some(e.code), None),
        Err(e) => ("failed", Some(e.code), None),
    };
    db.execute(
        "UPDATE owner_controls SET state=?2,error=?3,selection=?4,path=NULL,body=NULL,device=NULL,
        pid=NULL,started=NULL,done_at=CASE WHEN ?2='done' THEN unixepoch() END
        WHERE action_id=?1 AND state='executing'",
        params![job.action, state, error, selection],
    )?;
    Ok(false)
}

fn drain(lane: Lane) {
    let mut retry_after = 0i64;
    let db = loop {
        if let Ok(db) = open(&lane.0) {
            break db;
        }
        std::thread::sleep(Duration::from_secs(1));
    };
    loop {
        WORKERS.begin_scan(&lane);
        let job = match claim_lane(&db, lane.1, retry_after) {
            Ok(Some(job)) => job,
            Ok(None) if retry_after != 0 => {
                // Scan every later request before revisiting busy work.
                // Back off per pass, not per item, with no locks held.
                std::thread::sleep(Duration::from_millis(100));
                retry_after = 0;
                continue;
            }
            Ok(None) => {
                if WORKERS.retire_if_idle(&lane) {
                    return;
                }
                continue;
            }
            Err(_) => {
                std::thread::sleep(Duration::from_secs(1));
                continue;
            }
        };
        #[cfg(test)]
        tests::before_dispatch(&job.action);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| job.run()))
            .unwrap_or_else(|_| {
                Err(AskError::new(
                    "outcome_unknown",
                    "Control execution interrupted",
                ))
            });
        // Retrying journal finalization cannot re-enter a business operation.
        let requeued = loop {
            match complete(&db, &job, &result) {
                Ok(requeued) => break requeued,
                Err(_) => std::thread::sleep(Duration::from_secs(1)),
            }
        };
        if requeued {
            retry_after = job.seq;
            continue;
        }
        let result = if matches!(
            disposition(&result),
            Disposition::Unknown | Disposition::Retry
        ) && !result
            .as_ref()
            .is_err_and(|e| e.code == "idempotency_conflict")
        {
            // Even the fast path must report uncertainty explicitly. An
            // authoritative result may already have survived the failure.
            match entry(&db, &job.action) {
                Ok(Some(row)) if row.operation == job.operation && row.digest == job.digest => {
                    row.reply()
                }
                _ => Err(
                    AskError::new("outcome_unknown", "Inspect the original actionId")
                        .with(json!({"actionId":job.action,"outcomeUnknown":true})),
                ),
            }
        } else {
            result
        };
        if let Some(sender) = WORKERS.take_waiter(&lane, &job.action) {
            let _ = sender.try_send(result);
        }
    }
}

/// Startup may recover unclaimed work. Never re-dispatch a job whose process
/// died after claim. Another management process may still own its claim.
pub(crate) fn recover() -> anyhow::Result<()> {
    let file = path()?;
    if !file.try_exists()? {
        return Ok(());
    }
    let db = open(&file)?;
    let mut after = 0i64;
    loop {
        let next = db
            .query_row(
                "SELECT seq,action_id,pid,started,state FROM owner_controls WHERE
             state IN ('executing','settling','unknown') AND seq>?1 ORDER BY seq LIMIT 1",
                [after],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Option<u32>>(2)?,
                        r.get::<_, Option<i64>>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                },
            )
            .optional()?;
        let Some((seq, action, pid, started, state)) = next else {
            break;
        };
        after = seq;
        if let Some(pid) = pid {
            if crate::platform::process::process_liveness(pid) != Some(false)
                && start_time(pid).zip(started).is_none_or(|(a, b)| a == b)
            {
                continue;
            }
        }
        if let Ok(found) = original(&action) {
            if record_existing(&db, &action, &state, &found)? {
                continue;
            }
        }
        if state == "executing" {
            db.execute("UPDATE owner_controls SET state='unknown',path=NULL,body=NULL,device=NULL,pid=NULL,started=NULL
                WHERE seq=?1 AND state='executing' AND pid=?2",params![seq,pid])?;
        }
    }
    wake(&file, true, None)?;
    wake(&file, false, None)
}

#[cfg(test)]
#[path = "control_queue_tests.rs"]
pub(crate) mod tests;

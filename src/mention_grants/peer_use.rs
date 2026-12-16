//! Each remote read is admitted independently by both direct peers.
use super::peer::{require_rights, resolve_pair};
use crate::peers::store::Peer;
use anyhow::{ensure, Result};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Operation {
    Read,
    See,
}
impl Operation {
    fn right(self) -> i64 {
        match self {
            Self::Read => 8,
            Self::See => 1,
        }
    }
    fn kind(self) -> &'static str {
        match self {
            Self::Read => "artifact",
            Self::See => "agent",
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Use {
    operation: Operation,
    grant_id: String,
    use_id: String,
    recipient_session: String,
    resource_id: String,
    version: i64,
    cursor: u64,
}

fn digest(request: &Use) -> Result<String> {
    crate::management::v2::native_requests::canonical_request_sha256(&serde_json::to_value(
        request,
    )?)
}

fn active(db: &Connection, peer: &Peer, req: &Use, side: &str, now: i64) -> Result<bool> {
    require_rights(peer, req.operation.right())?;
    let local = crate::peers::pair::host();
    let (recipient, resource) = if side == "recipient" {
        (&local, &peer.host_id)
    } else {
        (&peer.host_id, &local)
    };
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM effective_grants g JOIN peer_grants p ON p.grant_id=g.id
        WHERE g.id=?1 AND p.side=?2 AND p.peer_id=?3 AND p.peer_created_at=?4 AND p.peer_revision=?5
        AND g.recipient_host=?6 AND g.resource_host=?7 AND g.recipient_session=?8 AND g.resource_id=?9
        AND g.version=?10 AND g.resource_kind=?12 AND (g.rights & ?13)=?13 AND g.parent_id IS NULL
        AND g.revoked_ms IS NULL AND (g.expires_ms IS NULL OR g.expires_ms>?11))",
        params![req.grant_id,side,peer.peer_id,peer.created_at,i64::try_from(peer.grant_revision())?,
            recipient,resource,req.recipient_session,req.resource_id,req.version,now,req.operation.kind(),req.operation.right()],|r|r.get(0))?)
}

pub(crate) fn remote_read(
    session: &str,
    id: &str,
    version: i64,
    cursor: u64,
) -> Result<Option<Value>> {
    remote_use(session, None, id, version, cursor, Operation::Read, None)
}

pub(crate) fn remote_see(session: &str, host: &str, id: &str) -> Result<Option<Value>> {
    remote_use(session, Some(host), id, 0, 0, Operation::See, None)
}

pub(crate) fn remote_read_exact(session: &str, host: &str, id: &str, version: i64, grant: &str) -> Result<bool> {
    Ok(remote_use(session, Some(host), id, version, 0, Operation::Read, Some(grant))?.is_some())
}

/// Check the resource host's existing exact grant before transmitting an
/// image or downgrading it to a notice on an older paired host.
pub(crate) fn resource_read_exact(peer:&Peer, session:&str, artifact:&str, version:i64, grant:&str)->Result<bool> {
    let path=crate::config::paths::runtime_dir()?.join("mention-grants/mention-grants-v1.sqlite3");
    if !path.is_file() {return Ok(false);}
    let db=Connection::open_with_flags(path,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    active(&db,peer,&Use{operation:Operation::Read,grant_id:grant.into(),use_id:String::new(),
        recipient_session:session.into(),resource_id:artifact.into(),version,cursor:0},
        "resource",chrono::Utc::now().timestamp_millis())
}

fn remote_use(
    session: &str,
    host_filter: Option<&str>,
    id: &str,
    version: i64,
    cursor: u64,
    operation: Operation,
    grant_filter: Option<&str>,
) -> Result<Option<Value>> {
    let dir = crate::config::paths::runtime_dir()?.join("mention-grants");
    if !dir.join("mention-grants-v1.sqlite3").is_file() {
        return Ok(None);
    }
    let db = super::open(&dir)?;
    let now = chrono::Utc::now().timestamp_millis();
    let mut query=db.prepare("SELECT g.id,g.resource_host,0 FROM effective_grants g JOIN peer_grants p ON g.id=p.grant_id WHERE p.side='recipient'
        AND g.recipient_host=?1 AND g.recipient_session=?2 AND g.resource_id=?3
        AND g.version=?4 AND g.resource_kind=?6 AND (?7 IS NULL OR g.resource_host=?7) AND g.revoked_ms IS NULL AND (g.expires_ms IS NULL OR g.expires_ms>?5)
        AND (?8 IS NULL OR g.id=?8)
        UNION ALL SELECT child_id,resource_host,1 FROM peer_child_decisions WHERE phase='active' AND target_host=?1
        AND target_session=?2 AND (?7 IS NULL OR resource_host=?7) AND json_extract(ticket_json,'$.resource.kind')=?6
        AND coalesce(json_extract(ticket_json,'$.resource.artifactId'),json_extract(ticket_json,'$.resource.agent.sessionId'))=?3
        AND coalesce(json_extract(ticket_json,'$.resource.version'),0)=?4
        AND (json_extract(ticket_json,'$.expiresMs') IS NULL OR json_extract(ticket_json,'$.expiresMs')>?5)
        AND (?8 IS NULL OR child_id=?8)
        ORDER BY 2,3,1")?;
    let rows = query
        .query_map(
            params![
                crate::peers::pair::host(),
                session,
                id,
                version,
                now,
                operation.kind(),
                host_filter,
                grant_filter
            ],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(query);
    let Some((_, host, _)) = rows.first() else {
        return Ok(None);
    };
    ensure!(rows.iter().all(|(_, h, _)| h == host), "resourceAmbiguous");
    let mut last_error = None;
    for (grant_id, _, child) in &rows {
        if *child {
            return super::peer_child::usage::read_filtered(session, Some(host), id, version, cursor, grant_filter);
        }
        let req = Use {
            operation,
            grant_id: grant_id.clone(),
            use_id: uuid::Uuid::new_v4().to_string(),
            recipient_session: session.into(),
            resource_id: id.into(),
            version,
            cursor,
        };
        match use_root(&db, host, req) {
            Ok(result) => return Ok(result),
            Err(e)
                if e.downcast_ref::<crate::peers::Error>()
                    .is_some_and(|peer| peer.is_transport())
                    || e.to_string() == "peerUnavailable" =>
            {
                return Err(e)
            }
            Err(e) => last_error = Some(e),
        }
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("grantNotFound")))
}

fn use_root(db: &Connection, host: &str, req: Use) -> Result<Option<Value>> {
    let peer = resolve_pair(host)?;
    let now = chrono::Utc::now().timestamp_millis();
    ensure!(active(db, &peer, &req, "recipient", now)?, "grantRevoked");
    db.execute("DELETE FROM pending_peer_uses WHERE expires_ms<=?1", [now])?;
    db.execute("INSERT INTO pending_peer_uses(use_id,grant_id,peer_id,request_digest,expires_ms) VALUES (?1,?2,?3,?4,?5)",
        params![req.use_id,req.grant_id,peer.peer_id,digest(&req)?,now+30_000])?;
    let response = crate::peers::client::call(
        &crate::peers::store::Store::open()?,
        &peer,
        "POST",
        match req.operation {
            Operation::Read => "/peer/v1/mention-grants/read",
            Operation::See => "/peer/v1/mention-grants/see",
        },
        Some(&serde_json::to_value(&req)?),
    );
    db.execute(
        "DELETE FROM pending_peer_uses WHERE use_id=?1",
        [&req.use_id],
    )?;
    let response = response?;
    projected(
        response,
        &req.resource_id,
        host,
        req.version,
        matches!(req.operation, Operation::See),
    )
}

pub(super) fn projected(
    response: Value,
    id: &str,
    host: &str,
    version: i64,
    see: bool,
) -> Result<Option<Value>> {
    if see {
        ensure!(
            response["id"] == id && response["host"] == host,
            "peerPolicyDenied"
        );
        let name = response["name"]
            .as_str()
            .filter(|n| n.len() <= 256 && !n.chars().any(char::is_control));
        return Ok(Some(
            json!({"id":id,"host":host,"name":name,"mentionGrant":true}),
        ));
    }
    // The resource host supplies untrusted contents. Forward only the fixed
    // artifact result fields after checking the echoed version and identity.
    ensure!(
        response["ok"] == true && response["artifact_id"] == id && response["version"] == version,
        "peerPolicyDenied"
    );
    let mut result = json!({});
    for key in [
        "ok",
        "artifact_id",
        "version",
        "name",
        "bytes",
        "media_type",
        "binary",
        "cursor",
        "next_cursor",
        "text",
    ] {
        if let Some(value) = response.get(key) {
            result[key] = value.clone();
        }
    }
    Ok(Some(result))
}

pub(crate) fn validate_use(db: &mut Connection, peer: &Peer, req: Use, now: i64) -> Result<Value> {
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    ensure!(active(&tx, peer, &req, "recipient", now)?, "grantRevoked");
    ensure!(
        tx.execute(
            "DELETE FROM pending_peer_uses WHERE use_id=?1 AND grant_id=?2 AND peer_id=?3
        AND request_digest=?4 AND expires_ms>?5",
            params![req.use_id, req.grant_id, peer.peer_id, digest(&req)?, now]
        )? == 1,
        "peerPolicyDenied"
    );
    tx.commit()?;
    Ok(json!({"useId":req.use_id,"active":true}))
}

pub(crate) fn serve(db: &Connection, peer: &Peer, req: Use, now: i64, see: bool) -> Result<Value> {
    ensure!(
        see == matches!(req.operation, Operation::See),
        "invalidIntent"
    );
    ensure!(active(db, peer, &req, "resource", now)?, "grantRevoked");
    let response = crate::peers::client::call(
        &crate::peers::store::Store::open()?,
        peer,
        "POST",
        "/peer/v1/mention-grants/validate-use",
        Some(&serde_json::to_value(&req)?),
    )?;
    ensure!(
        response["active"] == true && response["useId"] == req.use_id,
        "peerPolicyDenied"
    );
    ensure!(
        active(
            db,
            peer,
            &req,
            "resource",
            chrono::Utc::now().timestamp_millis()
        )?,
        "grantRevoked"
    );
    if see {
        let directory = crate::asks::directory::Directory::load()
            .map_err(|_| anyhow::anyhow!("persistenceUnavailable"))?;
        let agent = directory
            .get(&req.resource_id)
            .filter(|a| a.agent_enabled && !a.archived && crate::peers::policy::visible(peer, a))
            .ok_or_else(|| anyhow::anyhow!("resourceNotFound"))?;
        return Ok(
            json!({"id":agent.cutex_session_id,"name":agent.name,"host":crate::peers::pair::host()}),
        );
    }
    artifact_page(&req.resource_id, req.version, req.cursor,
        &format!("remote:{}:{}", peer.host_id, req.recipient_session))
}

pub(super) fn artifact_page(id: &str, version: i64, cursor: u64, reader: &str) -> Result<Value> {
    let store = crate::artifacts::store::ArtifactStore::open_default()?;
    let (a, v) = store
        .version(
            id,
            crate::artifacts::Which::Version(u64::try_from(version)?),
        )?
        .ok_or_else(|| anyhow::anyhow!("resourceNotFound"))?;
    ensure!(
        v.storage == "blob" && v.sha256.is_some() && a.archived_at.is_none(),
        "resourceNotFound"
    );
    let mut result = json!({"ok":true,"artifact_id":a.artifact_id,"version":v.version,"name":a.name,
        "bytes":v.bytes,"media_type":v.media_type,"cursor":null,"next_cursor":null,"text":null});
    let path = crate::artifacts::read::locate(&store, &v, &a.scope)
        .path
        .ok_or_else(|| anyhow::anyhow!("resourceNotFound"))?;
    let finish = |result| {
        crate::artifacts::version_notices::record_read(&store, id, v.version, reader, chrono::Utc::now());
        result
    };
    if !crate::artifacts::paths::is_text_media(&v.media_type) {
        result["binary"] = json!(true);
        return Ok(finish(result));
    }
    let (data, total) = crate::artifacts::read::window_for_version(&path, cursor, 8192, &v, &a.scope)?;
    let cursor = cursor.min(total);
    let Some(text) =
        crate::artifacts::read::text_of(&data, cursor.saturating_add(data.len() as u64) < total)
    else {
        result["binary"] = json!(true);
        return Ok(finish(result));
    };
    let end = cursor.saturating_add(text.len() as u64);
    result["cursor"] = json!(cursor);
    result["next_cursor"] = json!((end < total).then_some(end));
    result["text"] = json!(text);
    Ok(finish(result))
}

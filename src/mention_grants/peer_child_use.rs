//! Every child page and identity lookup consults the source, resource and
//! recipient. Coincident roles run the same checks locally.
use super::*;
use crate::mention_grants::peer_use::{artifact_page, projected};

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Use {
    child_id: String,
    ticket_digest: String,
    use_id: String,
    cursor: u64,
}

impl Use {
    fn digest(&self) -> Result<String> {
        crate::management::v2::native_requests::canonical_request_sha256(&serde_json::to_value(
            self,
        )?)
    }
}

fn load(db: &Connection, req: &Use, now: i64) -> Result<Ticket> {
    ensure!(uuid::Uuid::parse_str(&req.use_id).is_ok(), "invalidIntent");
    let raw: String = db
        .query_row(
            "SELECT ticket_json FROM peer_child_decisions WHERE child_id=?1
        AND ticket_digest=?2 AND phase='active'",
            params![req.child_id, req.ticket_digest],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| anyhow::anyhow!("grantNotFound"))?;
    let t: Ticket = serde_json::from_str(&raw)?;
    t.validate(now)?;
    ensure!(
        t.digest()? == req.ticket_digest && (t.right() == 8 || req.cursor == 0),
        "invalidIntent"
    );
    Ok(t)
}

fn active_on_host(db: &Connection, t: &Ticket, local: &str, now: i64) -> Result<()> {
    let bindings = pairings(t, local)?;
    ensure!(
        decision(db, t, &bindings, now)? == "active",
        "grantNotFound"
    );
    if local == t.issuer.host_id || local == t.resource_host() {
        verify_parent(db, t, local, &bindings, now)?;
        let active:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM grants WHERE id=?1 AND parent_id=?2 AND revoked_ms IS NULL AND
            (expires_ms IS NULL OR expires_ms>?3))",params![t.child_id,t.parent_id,now],|r|r.get(0))?;
        ensure!(active, "grantRevoked");
    }
    if local == t.issuer.host_id {
        let roster = crate::memory::load_agent_management_directory()?;
        source_scope(db, &roster, &t.issuer, &t.target, &t.project_id)?;
    }
    if local == t.target.host_id && local != t.issuer.host_id {
        local_target(db, t, &peer::resolve_pair(&t.issuer.host_id)?)?;
    }
    Ok(())
}

fn authenticate(peer: &Peer, t: &Ticket, host: &str, local: &str) -> Result<()> {
    ensure!(peer.host_id == host && host != local, "peerPolicyDenied");
    let pairs = pairings(t, local)?;
    ensure!(
        pairs.get(host).is_some_and(|v| v["peerId"] == peer.peer_id
            && v["createdAt"] == peer.created_at
            && v["revision"] == peer.grant_revision()),
        "peerPolicyDenied"
    );
    Ok(())
}

fn consume(db: &Connection, req: &Use, now: i64) -> Result<()> {
    ensure!(db.execute("DELETE FROM peer_child_uses WHERE use_id=?1 AND child_id=?2 AND digest=?3 AND expires_ms>?4",
        params![req.use_id,req.child_id,req.digest()?,now])?==1,"peerPolicyDenied");
    Ok(())
}

fn call(host: &str, path: &str, req: &Use) -> Result<Value> {
    let peer = peer::resolve_pair(host)?;
    let result = crate::peers::client::call(
        &crate::peers::store::Store::open()?,
        &peer,
        "POST",
        path,
        Some(&serde_json::to_value(req)?),
    )
    .map_err(|e| {
        anyhow::anyhow!(if e.is_transport() {
            "peerUnavailable".to_string()
        } else {
            e.code
        })
    })?;
    ensure!(
        result["useId"] == req.use_id && result["digest"] == req.digest()?,
        "peerPolicyDenied"
    );
    Ok(result)
}

pub(crate) fn authorize(
    db: &Connection,
    requester: &Peer,
    req: Use,
    source: bool,
    now: i64,
) -> Result<Value> {
    let local = crate::peers::pair::host();
    let t = load(db, &req, now)?;
    authenticate(requester, &t, t.resource_host(), &local)?;
    ensure!(
        (source && local == t.issuer.host_id) || (!source && local == t.target.host_id),
        "peerPolicyDenied"
    );
    active_on_host(db, &t, &local, now)?;
    if !source {
        consume(db, &req, now)?;
    }
    Ok(json!({"digest":req.digest()?,"useId":req.use_id,"active":true}))
}

pub(crate) fn serve(
    db: &Connection,
    requester: Option<&Peer>,
    req: &Use,
    now: i64,
) -> Result<Value> {
    let local = crate::peers::pair::host();
    let t = load(db, req, now)?;
    ensure!(local == t.resource_host(), "peerPolicyDenied");
    if let Some(requester) = requester {
        authenticate(requester, &t, &t.target.host_id, &local)?;
    } else {
        ensure!(local == t.target.host_id, "peerPolicyDenied");
    }
    active_on_host(db, &t, &local, now)?;
    if local != t.issuer.host_id {
        ensure!(
            call(
                &t.issuer.host_id,
                "/peer/v1/mention-grants/child-source-use",
                req
            )?["active"]
                == true,
            "peerPolicyDenied"
        );
    }
    if local == t.target.host_id {
        consume(db, req, now)?;
    } else {
        ensure!(
            call(
                &t.target.host_id,
                "/peer/v1/mention-grants/child-target-use",
                req
            )?["active"]
                == true,
            "peerPolicyDenied"
        );
    }
    active_on_host(db, &t, &local, chrono::Utc::now().timestamp_millis())?;
    let page = match &t.resource {
        Resource::Agent { agent } => {
            let dir = crate::asks::directory::Directory::load()
                .map_err(|_| anyhow::anyhow!("persistenceUnavailable"))?;
            let row = dir
                .get(&agent.session_id)
                .filter(|r| r.agent_enabled && !r.archived)
                .ok_or_else(|| anyhow::anyhow!("resourceNotFound"))?;
            for host in [&t.issuer.host_id, &t.target.host_id] {
                if host != &local {
                    ensure!(
                        crate::peers::policy::visible(&peer::resolve_pair(host)?, row),
                        "peerPolicyDenied"
                    );
                }
            }
            json!({"id":agent.session_id,"host":local,"name":row.name})
        }
        Resource::Artifact {
            artifact_id,
            version,
            ..
        } => {
            let reader = if t.target.host_id == local { t.target.session_id.clone() }
                else { format!("remote:{}:{}", t.target.host_id, t.target.session_id) };
            artifact_page(artifact_id, *version, req.cursor, &reader)?
        },
    };
    Ok(json!({"digest":req.digest()?,"useId":req.use_id,"page":page}))
}

pub(crate) fn read(
    session: &str,
    host: Option<&str>,
    id: &str,
    version: i64,
    cursor: u64,
) -> Result<Option<Value>> {
    read_filtered(session, host, id, version, cursor, None)
}

pub(crate) fn read_filtered(
    session: &str,
    host: Option<&str>,
    id: &str,
    version: i64,
    cursor: u64,
    grant_filter: Option<&str>,
) -> Result<Option<Value>> {
    let local = crate::peers::pair::host();
    let dir = crate::config::paths::runtime_dir()?.join("mention-grants");
    if !dir.join("mention-grants-v1.sqlite3").is_file() {
        return Ok(None);
    }
    let db = crate::mention_grants::open(&dir)?;
    let now = chrono::Utc::now().timestamp_millis();
    let mut stmt=db.prepare("SELECT child_id,ticket_digest,resource_host FROM peer_child_decisions WHERE phase='active'
        AND target_host=?1 AND target_session=?2 AND (?3 IS NULL OR resource_host=?3) AND
        (json_extract(ticket_json,'$.expiresMs') IS NULL OR json_extract(ticket_json,'$.expiresMs')>?6) AND
        ((?5=0 AND json_extract(ticket_json,'$.resource.kind')='agent' AND json_extract(ticket_json,'$.resource.agent.sessionId')=?4)
        OR (?5>0 AND json_extract(ticket_json,'$.resource.kind')='artifact' AND json_extract(ticket_json,'$.resource.artifactId')=?4
        AND json_extract(ticket_json,'$.resource.version')=?5))
        AND (?7 IS NULL OR child_id=?7) ORDER BY resource_host,child_id")?;
    let candidates = stmt
        .query_map(params![local, session, host, id, version, now, grant_filter], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(stmt);
    let Some((_, _, first_host)) = candidates.first() else {
        return Ok(None);
    };
    ensure!(
        candidates.iter().all(|(_, _, h)| h == first_host),
        "resourceAmbiguous"
    );
    db.execute("DELETE FROM peer_child_uses WHERE expires_ms<=?1", [now])?;
    let mut last_error = None;
    for (child_id, ticket_digest, resource) in candidates {
        let req = Use {
            child_id,
            ticket_digest,
            use_id: uuid::Uuid::new_v4().to_string(),
            cursor,
        };
        let checked = || -> Result<Value> {
            let now = chrono::Utc::now().timestamp_millis();
            let t = load(&db, &req, now)?;
            active_on_host(&db, &t, &local, now)?;
            db.execute(
                "INSERT INTO peer_child_uses VALUES(?1,?2,?3,?4)",
                params![req.use_id, req.child_id, req.digest()?, now + 30_000],
            )?;
            if resource == local {
                serve(&db, None, &req, now)
            } else {
                call(&resource, "/peer/v1/mention-grants/child-read", &req)
            }
        };
        let response = checked();
        db.execute("DELETE FROM peer_child_uses WHERE use_id=?1", [&req.use_id])?;
        match response {
            Ok(v) => return projected(v["page"].clone(), id, &resource, version, version == 0),
            Err(e) => last_error = Some(e),
        }
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("grantNotFound")))
}

use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde_json::{json, Value};

const FIELDS: &str = "g.id,g.parent_id,g.revision,g.issuer_host,g.issuer_session,g.issuer_project,
    g.recipient_host,g.recipient_session,g.resource_host,g.resource_kind,g.resource_id,g.version,
    g.rights,g.created_ms,g.expires_ms,g.revoked_ms,g.message_id,
    (SELECT count(*) FROM grants c WHERE c.parent_id=g.id),
    (EXISTS(SELECT 1 FROM peer_child_revocations q JOIN peer_child_decisions d USING(child_id) WHERE q.acknowledged_ms IS NULL AND (d.child_id=g.id OR d.parent_id=g.id)) OR EXISTS(SELECT 1 FROM peer_revocations q WHERE q.acknowledged_ms IS NULL AND
       (q.grant_id=g.id OR q.grant_id IN (SELECT c.id FROM grants c WHERE c.parent_id=g.id)))), EXISTS(SELECT 1 FROM provisional_grants p WHERE p.id=g.id)";

fn iso(ms: i64) -> rusqlite::Result<String> {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .map(|t| t.to_rfc3339())
        .ok_or(rusqlite::Error::IntegralValueOutOfRange(0, ms))
}

fn view(row: &Row<'_>, now: i64) -> rusqlite::Result<Value> {
    let parent: Option<String> = row.get(1)?;
    let issuer_host: String = row.get(3)?;
    let issuer_session: Option<String> = row.get(4)?;
    let issuer = match issuer_session {
        Some(session) => json!({"kind":"agent","agent":{"hostId":issuer_host,"sessionId":session},
            "projectId":row.get::<_,String>(5)?}),
        None => json!({"kind":"owner","hostId":issuer_host}),
    };
    let host: String = row.get(8)?;
    let id: String = row.get(10)?;
    let resource = match row.get::<_, String>(9)?.as_str() {
        "agent" => json!({"kind":"agent","agent":{"hostId":host,"sessionId":id}}),
        "artifact" => {
            json!({"kind":"artifact","hostId":host,"artifactId":id,"version":row.get::<_,i64>(11)?})
        }
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    let mask: i64 = row.get(12)?;
    let rights: Vec<_> = [(1, "see"), (2, "message"), (4, "delegate"), (8, "read")]
        .into_iter()
        .filter_map(|(bit, name)| (mask & bit != 0).then_some(name))
        .collect();
    let expires: Option<i64> = row.get(14)?;
    let revoked: Option<i64> = row.get(15)?;
    let state = if revoked.is_some() {
        "revoked"
    } else if row.get::<_,bool>(19)? {
        "pending"
    } else if expires.is_some_and(|t| t <= now) {
        "expired"
    } else {
        "active"
    };
    Ok(
        json!({"grantId":row.get::<_,String>(0)?,"parentId":parent,"depth":u8::from(parent.is_some()),
        "revision":row.get::<_,i64>(2)?,"issuer":issuer,"recipient":{"hostId":row.get::<_,String>(6)?,
        "sessionId":row.get::<_,String>(7)?},"resource":resource,"rights":rights,
        "createdAt":iso(row.get(13)?)?,"expiresAt":expires.map(iso).transpose()?,
        "revokedAt":revoked.map(iso).transpose()?,"originMessageId":row.get::<_,String>(16)?,
        "state":state,"sync":if row.get::<_,bool>(18)?{"pending"}else{"confirmed"},"childCount":row.get::<_,i64>(17)?}),
    )
}

pub(crate) fn detail(db: &Connection, id: &str, now: i64) -> rusqlite::Result<Option<Value>> {
    db.query_row(
        &format!("SELECT {FIELDS} FROM grant_owner_rows g WHERE g.id=?1"),
        [id],
        |r| view(r, now),
    )
    .optional()
}

pub(crate) fn page(
    db: &Connection,
    parent: Option<&str>,
    state: Option<&str>,
    after: &str,
    limit: usize,
    now: i64,
) -> rusqlite::Result<Value> {
    let mut stmt = db.prepare(&format!(
        "SELECT {FIELDS} FROM grant_owner_rows g WHERE (g.parent_id IS ?1 OR (?1 IS NULL AND g.parent_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM grants p WHERE p.id=g.parent_id)))
        AND g.id>?2 AND (?3 IS NULL OR ?3=CASE WHEN g.revoked_ms IS NOT NULL THEN 'revoked'
            WHEN EXISTS(SELECT 1 FROM provisional_grants p WHERE p.id=g.id) THEN 'pending' WHEN g.expires_ms<=?4 THEN 'expired' ELSE 'active' END)
        ORDER BY g.id LIMIT ?5"
    ))?;
    let mut rows = stmt
        .query_map(params![parent, after, state, now, limit as i64 + 1], |r| {
            view(r, now)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next = if rows.len() > limit {
        rows.pop();
        rows.last().and_then(|r| r.get("grantId")).cloned()
    } else {
        None
    };
    Ok(json!({"items":rows,"nextCursor":next}))
}

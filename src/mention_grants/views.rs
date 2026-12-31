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
    } else if row.get::<_, bool>(19)? {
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
    recipient: Option<&str>,
    state: Option<&str>,
    after: &str,
    limit: usize,
    now: i64,
) -> rusqlite::Result<Value> {
    let mut stmt = db.prepare(&format!(
        "SELECT {FIELDS} FROM grant_owner_rows g WHERE (?6 IS NULL OR g.recipient_session=?6)
        AND ((?6 IS NOT NULL AND ?1 IS NULL) OR g.parent_id IS ?1 OR (?1 IS NULL AND g.parent_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM grants p WHERE p.id=g.parent_id)))
        AND g.id>?2 AND (?3 IS NULL OR ?3=CASE WHEN g.revoked_ms IS NOT NULL THEN 'revoked'
            WHEN EXISTS(SELECT 1 FROM provisional_grants p WHERE p.id=g.id) THEN 'pending' WHEN g.expires_ms<=?4 THEN 'expired' ELSE 'active' END)
        ORDER BY g.id LIMIT ?5"
    ))?;
    let mut rows = stmt
        .query_map(
            params![parent, after, state, now, limit as i64 + 1, recipient],
            |r| view(r, now),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next = if rows.len() > limit {
        rows.pop();
        rows.last().and_then(|r| r.get("grantId")).cloned()
    } else {
        None
    };
    Ok(json!({"items":rows,"nextCursor":next}))
}

pub(crate) struct ReachGrant {
    pub grant: Value,
    pub remote_message: bool,
    pub remote_delegate: bool,
}

pub(crate) fn contact_grants(
    session: &str,
    host: &str,
    now: i64,
    peers: &crate::peers::store::State,
) -> anyhow::Result<Vec<ReachGrant>> {
    let path =
        crate::config::paths::runtime_dir()?.join("mention-grants/mention-grants-v1.sqlite3");
    if !path.try_exists()? {
        return Ok(Vec::new());
    }
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    project_contact_grants(&db, session, host, now, peers)
}

fn project_contact_grants(
    db: &Connection,
    session: &str,
    host: &str,
    now: i64,
    peers: &crate::peers::store::State,
) -> anyhow::Result<Vec<ReachGrant>> {
    const PAGE_SIZE: usize = 128;
    let mut stmt = db.prepare(&format!("SELECT {FIELDS} FROM grant_owner_rows g WHERE g.recipient_host=:host
          AND g.recipient_session=:session AND g.id>:after AND g.resource_kind='agent' AND g.version=0
          AND g.rights & 7 != 0 AND (
            (g.resource_host=:host AND EXISTS(SELECT 1 FROM effective_grants e WHERE e.id=g.id) AND {}) OR
            (g.resource_host<>:host AND g.revoked_ms IS NULL AND (g.expires_ms IS NULL OR g.expires_ms>:now)
                AND (g.parent_id IS NOT NULL OR EXISTS(SELECT 1 FROM effective_grants e WHERE e.id=g.id))))
        ORDER BY g.id LIMIT {PAGE_SIZE}", super::LIVE_GRANT))?;
    let mut after = String::new();
    let mut rows = Vec::new();
    loop {
        let page = stmt.query_map(
            rusqlite::named_params! {
                ":host": host, ":session": session, ":after": after, ":now": now,
            },
            |row| Ok((row.get::<_, String>(0)?, view(row, now)?)),
        )?;
        let mut count = 0;
        for row in page {
            let (id, grant) = row?;
            after = id;
            let target = &grant["resource"]["agent"];
            let (mut remote_message, mut remote_delegate) = (false, false);
            if let Some((target_host, target_id)) =
                target["hostId"].as_str().zip(target["sessionId"].as_str())
            {
                if peers.settings.enabled && target_host != host && grant["parentId"].is_null() {
                    let rights = grant["rights"].as_array().expect("grant view has rights");
                    let includes = |right| rights.iter().any(|value| value.as_str() == Some(right));
                    for peer in peers
                        .peers
                        .values()
                        .filter(|peer| peer.host_id == target_host)
                    {
                        use super::peer_contact::{outbound_grant_current, Kind};
                        if !remote_message && includes("message") {
                            remote_message = outbound_grant_current(
                                db,
                                peer,
                                session,
                                target_id,
                                &after,
                                Kind::Message,
                                now,
                            )?;
                        }
                        if !remote_delegate && includes("delegate") {
                            remote_delegate = outbound_grant_current(
                                db,
                                peer,
                                session,
                                target_id,
                                &after,
                                Kind::Delegate,
                                now,
                            )?;
                        }
                    }
                }
            }
            rows.push(ReachGrant {
                grant,
                remote_message,
                remote_delegate,
            });
            count += 1;
        }
        if count < PAGE_SIZE {
            return Ok(rows);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peers::{policy::Export, store::Store};

    #[test]
    fn reach_grant_operations_use_the_exact_live_pair_and_grant() -> anyhow::Result<()> {
        let mut db = Connection::open_in_memory()?;
        super::super::migrate(&mut db)?;
        struct RemoveFixture(std::path::PathBuf);
        impl Drop for RemoveFixture {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let root = RemoveFixture(
            std::env::temp_dir().join(format!("reach-pair-{}", uuid::Uuid::new_v4())),
        );
        let store = Store::at(root.0.join("peers"));
        let mut peer = crate::peers::tests::peer();
        peer.host_id = "fixture-peer-reach".into();
        peer.negotiated_features.extend(
            [
                super::super::peer::FEATURE,
                "mention-grants.see.v1",
                "mention-grants.message.v1",
                "mention-grants.delegate.v1",
            ]
            .map(str::to_owned),
        );
        let id = peer.peer_id.clone();
        store.with(|state| {
            state.settings.enabled = true;
            state.peers.insert(id.clone(), peer.clone());
            Ok(())
        })?;
        let host = crate::peers::pair::host();
        let issue = |grant_id: &str,
                     peer: &crate::peers::store::Peer,
                     side: &str|
         -> anyhow::Result<()> {
            db.execute("INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,resource_host,resource_kind,
                resource_id,version,rights,message_id,created_ms)
                VALUES (?1,?2,?3,'sender',?2,'agent','target',0,7,'message',1)",
                params![grant_id,peer.host_id,host])?;
            db.execute(
                "INSERT INTO peer_grants VALUES (?1,?2,?3,?4,?5,'intent',1)",
                params![
                    grant_id,
                    peer.peer_id,
                    peer.created_at,
                    i64::try_from(peer.grant_revision())?,
                    side
                ],
            )?;
            Ok(())
        };
        let check = |grant_id: &str, expected| -> anyhow::Result<()> {
            let found = project_contact_grants(&db, "sender", &host, 10, &store.snapshot()?)?
                .into_iter()
                .find(|item| item.grant["grantId"] == grant_id)
                .expect("grant row");
            assert_eq!(
                (found.remote_message, found.remote_delegate),
                (expected, expected),
                "{grant_id}"
            );
            Ok(())
        };
        issue("before-export", &peer, "recipient")?;
        check("before-export", true)?;
        store.with(|state| {
            state.peers.get_mut(&id).unwrap().policy.inbound.exports =
                vec![Export::All { all: true }];
            Ok(())
        })?;
        check("before-export", false)?;
        issue("after-export", &store.get(&id)?, "recipient")?;
        issue("wrong-side", &store.get(&id)?, "resource")?;
        check("after-export", true)?;
        check("before-export", false)?;
        check("wrong-side", false)?;
        for enabled in [false, true] {
            store.with(|state| {
                state.peers.get_mut(&id).unwrap().enabled = enabled;
                Ok(())
            })?;
            check("after-export", false)?;
        }
        let current = store.get(&id)?;
        issue("after-enable", &current, "recipient")?;
        check("after-enable", true)?;
        store.with(|state| {
            state.peers.get_mut(&id).unwrap().created_at = "new-pairing".into();
            Ok(())
        })?;
        check("after-enable", false)?;
        let replacement = store.get(&id)?;
        issue("new-pairing", &replacement, "recipient")?;
        check("new-pairing", true)?;
        check("after-enable", false)?;
        store.with(|state| {
            state.peers.remove(&id);
            let mut replacement = replacement.clone();
            replacement.peer_id = crate::peers::tests::peer().peer_id;
            state.peers.insert(replacement.peer_id.clone(), replacement);
            Ok(())
        })?;
        check("new-pairing", false)?;
        Ok(())
    }
}

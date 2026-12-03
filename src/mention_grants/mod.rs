//! Persistent mention-grant state. Only the admitting owner-input path may write roots.
//! A separate store keeps the older input ledger readable on downgrade.

use anyhow::{bail, ensure, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::path::Path;
use std::time::Duration;

pub(crate) mod agent;
pub(crate) mod delivery;
pub(crate) mod peer;
pub(crate) mod peer_child;
pub(crate) mod peer_contact;
pub(crate) mod peer_envelope;
pub(crate) mod peer_revoke;
pub(crate) mod peer_use;
pub(crate) mod reshare;
pub(crate) mod views;
pub(crate) mod wire;

/// Identities for the minimal roster projection. Full agent-list rows and
/// interaction policies must continue to use the ordinary directory boundary.
pub(crate) fn visible_local_agents(caller: &str) -> Result<std::collections::BTreeSet<String>> {
    let path =
        crate::config::paths::runtime_dir()?.join("mention-grants/mention-grants-v1.sqlite3");
    if !path.is_file() {
        return Ok(Default::default());
    }
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(Duration::from_secs(5))?;
    let host = crate::peers::pair::host();
    let mut query = db.prepare(
        "SELECT DISTINCT resource_id FROM effective_grants WHERE parent_id IS NULL
            AND issuer_host=?1 AND recipient_host=?1 AND recipient_session=?2
        AND resource_host=?1 AND resource_kind='agent' AND (rights & 1)=1 AND revoked_ms IS NULL
        AND (expires_ms IS NULL OR expires_ms>?3)",
    )?;
    let mut ids: std::collections::BTreeSet<String> = query
        .query_map(
            params![host, caller, chrono::Utc::now().timestamp_millis()],
            |r| r.get(0),
        )?
        .collect::<rusqlite::Result<_>>()?;
    ids.extend(
        reshare::readable_children(
            &db,
            &host,
            caller,
            "agent",
            chrono::Utc::now().timestamp_millis(),
        )?
        .into_iter()
        .map(|(id, _)| id),
    );
    Ok(ids)
}

/// Local contact rights are issued only by an owner and cannot be reshared.
#[derive(Clone, Copy)]
pub(crate) enum Contact {
    Message = 2,
    Delegate = 4,
}

pub(crate) fn permits_contact(caller: &str, target: &str, right: Contact) -> bool {
    checked_contact(caller, target, right).unwrap_or(false)
}

pub(crate) fn checked_contact(caller: &str, target: &str, right: Contact) -> Result<bool> {
    let path = crate::config::paths::runtime_dir()?.join("mention-grants/mention-grants-v1.sqlite3");
    match path.metadata() {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    }
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(Duration::from_secs(5))?;
    let host = crate::peers::pair::host();
    eligible(
        &db,
        (&host, caller),
        (&host, "agent", target, 0),
        right as i64,
        chrono::Utc::now().timestamp_millis(),
    )
}

/// Grant-only reads require an explicit pinned version and a local owner
/// root. Child and peer grants require live authority checks on their hosts.
pub(crate) fn communication_attachment_readable(
    session: &str, host: &str, artifact: &str, version: i64, grant: &str,
) -> Result<bool> {
    if version <= 0 || !crate::artifacts::is_artifact_id(artifact)
        || grant.is_empty() || grant.len() > 128 || host.is_empty() || host.len() > 128 {
        return Ok(false);
    }
    let local = crate::peers::pair::host();
    if host != local {
        return peer_use::remote_read_exact(session, host, artifact, version, grant);
    }
    let path = crate::config::paths::runtime_dir()?.join("mention-grants/mention-grants-v1.sqlite3");
    if !path.is_file() {
        return Ok(false);
    }
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(Duration::from_secs(5))?;
    let now = chrono::Utc::now().timestamp_millis();
    let root: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM effective_grants
        WHERE id=?1 AND parent_id IS NULL AND issuer_host=?2 AND recipient_host=?2 AND resource_host=?2
        AND recipient_session=?3 AND resource_kind='artifact' AND resource_id=?4 AND version=?5
        AND rights=8 AND revoked_ms IS NULL AND (expires_ms IS NULL OR expires_ms>?6))",
        params![grant, local, session, artifact, version, now], |row| row.get(0))?;
    if root || reshare::readable_children_for_grant(&db, &local, session, "artifact", now, Some(grant))?
        .contains(&(artifact.into(), version)) {
        return Ok(true);
    }
    Ok(peer_child::usage::read_filtered(session, Some(host), artifact, version, 0, Some(grant))?.is_some())
}

pub(crate) fn local_root_readable(session: &str, artifact: &str, version: i64) -> Result<bool> {
    let path =
        crate::config::paths::runtime_dir()?.join("mention-grants/mention-grants-v1.sqlite3");
    if !path.is_file() {
        return Ok(false);
    }
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(Duration::from_secs(5))?;
    let host = crate::peers::pair::host();
    let result = db
        .query_row(
            "SELECT 1 FROM effective_grants WHERE parent_id IS NULL AND issuer_host=?1
        AND recipient_host=?1 AND resource_host=?1 AND recipient_session=?2
        AND resource_kind='artifact' AND resource_id=?3 AND version=?4 AND rights=8
        AND revoked_ms IS NULL AND (expires_ms IS NULL OR expires_ms>?5) LIMIT 1",
            params![
                host,
                session,
                artifact,
                version,
                chrono::Utc::now().timestamp_millis()
            ],
            |_| Ok(()),
        )
        .optional()?;
    Ok(result.is_some()
        || reshare::readable_children(
            &db,
            &host,
            session,
            "artifact",
            chrono::Utc::now().timestamp_millis(),
        )?
        .contains(&(artifact.to_owned(), version)))
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Receipt {
    pub state: String,
    pub grant_ids: Vec<String>,
}

pub(crate) fn receipt(db: &Connection, session: &str, message: &str) -> Result<Option<Receipt>> {
    let state = db
        .query_row(
            "SELECT state FROM submissions WHERE recipient_session=?1 AND message_id=?2",
            params![session, message],
            |r| r.get(0),
        )
        .optional()?;
    let Some(state) = state else { return Ok(None) };
    if state == "failed" {
        return Ok(Some(Receipt {
            state,
            grant_ids: Vec::new(),
        }));
    }
    let mut query = db.prepare("SELECT g.id FROM grants g WHERE g.recipient_session=?1 AND g.message_id=?2 AND g.parent_id IS NULL
        AND (g.recipient_host=g.resource_host OR EXISTS(SELECT 1 FROM peer_grants p WHERE p.grant_id=g.id AND p.side='recipient')) ORDER BY g.id")?;
    let grant_ids = query
        .query_map(params![session, message], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(Some(Receipt { state, grant_ids }))
}

/// Finalize only after durable input admission is known. An identical retry
/// preserves the original grant IDs, expiry and any subsequent revocation.
pub(crate) fn accept_local(
    db: &mut Connection,
    recipient: &wire::Agent,
    message: &str,
    digest: &str,
    envelope: &wire::Envelope,
    now_ms: i64,
) -> Result<Receipt> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let result = accept_in_transaction(&tx, recipient, message, digest, envelope, now_ms)?;
    tx.commit()?;
    Ok(result)
}

fn accept_in_transaction(
    tx: &rusqlite::Transaction<'_>,
    recipient: &wire::Agent,
    message: &str,
    digest: &str,
    envelope: &wire::Envelope,
    now_ms: i64,
) -> Result<Receipt> {
    envelope.validate_for(recipient)?;
    let state: Option<(String, String)> = tx
        .query_row(
            "SELECT digest,state FROM submissions WHERE recipient_session=?1 AND message_id=?2",
            params![recipient.session_id, message],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (stored_digest, state) = state.ok_or_else(|| anyhow::anyhow!("submission missing"))?;
    ensure!(stored_digest == digest, "actionConflict");
    if state != "accepted" {
        ensure!(state == "pending", "submission failed");
        let released: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM submission_delivery WHERE recipient_session=?1
             AND message_id=?2 AND json_extract(payload_json,'$.rootsReleased')=1)",
            params![recipient.session_id, message],
            |row| row.get(0),
        )?;
        if !released {
            insert_roots(tx, recipient, message, envelope, now_ms)?;
        }
        tx.execute(
            "UPDATE submissions SET state='accepted' WHERE recipient_session=?1 AND message_id=?2",
            params![recipient.session_id, message],
        )?;
    }
    let result = receipt(tx, &recipient.session_id, message)?
        .ok_or_else(|| anyhow::anyhow!("submission missing"))?;
    Ok(result)
}

/// Bind the durable owner input and all its grants before ordinary dispatch.
pub(crate) fn release_submission(
    db: &mut Connection,
    recipient: &wire::Agent,
    message: &str,
    digest: &str,
    dispatch: &str,
    envelope: &wire::Envelope,
    now_ms: i64,
) -> Result<()> {
    envelope.validate_for(recipient)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let armed = tx.execute(
        "UPDATE submission_delivery SET payload_json=json_set(payload_json,
         '$.dispatchArmed',json('true'),'$.rootsReleased',json('true'))
         WHERE recipient_session=?1 AND message_id=?2 AND outcome_json IS NULL
         AND json_extract(payload_json,'$.dispatchArmed')=0 AND json_extract(payload_json,'$.dispatchId')=?3
         AND EXISTS(SELECT 1 FROM submissions WHERE recipient_session=?1 AND message_id=?2
         AND digest=?4 AND state='pending')",
        params![recipient.session_id,message,dispatch,digest],
    )?;
    ensure!(armed == 1, "receiptPending");
    insert_roots(&tx, recipient, message, envelope, now_ms)?;
    tx.commit()?;
    Ok(())
}

fn insert_roots(
    tx: &rusqlite::Transaction<'_>,
    recipient: &wire::Agent,
    message: &str,
    envelope: &wire::Envelope,
    now_ms: i64,
) -> Result<()> {
    for item in &envelope.items {
        let intent = &item.intent;
        if peer::resource_host(intent) != recipient.host_id {
            peer::activate_mirror(tx, message, intent)?;
            continue;
        }
        let (host, kind, id, version) = match &intent.resource {
            wire::Resource::Agent { agent } => (&agent.host_id, "agent", &agent.session_id, 0),
            wire::Resource::Artifact {
                host_id,
                artifact_id,
                version,
            } => (host_id, "artifact", artifact_id, *version),
        };
        ensure!(
            host == &recipient.host_id && item.preparation_id.is_none(),
            "peer preparation required"
        );
        tx.execute(
            "INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,resource_host,
                 resource_kind,resource_id,version,rights,message_id,created_ms,expires_ms)
                 VALUES (?1,?2,?2,?3,?2,?4,?5,?6,?7,?8,?9,?10)",
            params![
                uuid::Uuid::new_v4().to_string(),
                host,
                recipient.session_id,
                kind,
                id,
                version,
                intent.right_mask(),
                message,
                now_ms,
                intent.duration.expiry_ms(now_ms)?
            ],
        )?;
    }
    Ok(())
}

pub(crate) fn finalize_submission(
    db: &mut Connection,
    recipient: &wire::Agent,
    message: &str,
    digest: &str,
    envelope: &wire::Envelope,
    mut outcome: serde_json::Value,
    now_ms: i64,
) -> Result<serde_json::Value> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let receipt = accept_in_transaction(&tx, recipient, message, digest, envelope, now_ms)?;
    // The live sender and a concurrent receipt lookup may both observe
    // durable delivery. Return exactly the first committed response.
    let existing: Option<String> = tx.query_row(
        "SELECT outcome_json FROM submission_delivery WHERE recipient_session=?1 AND message_id=?2",
        params![recipient.session_id, message],
        |r| r.get(0),
    )?;
    if let Some(existing) = existing {
        return Ok(serde_json::from_str(&existing)?);
    }
    outcome.as_object_mut().ok_or_else(||anyhow::anyhow!("invalid submit result"))?
        .insert("mentionGrantReceipt".into(),serde_json::json!({"messageId":message,"state":receipt.state,"grantIds":receipt.grant_ids}));
    delivery::complete(&tx, &recipient.session_id, message, &outcome)?;
    tx.commit()?;
    Ok(outcome)
}

/// Root and children are tombstoned by the same transaction (see 001.sql).
pub(crate) fn revoke(
    db: &mut Connection,
    id: &str,
    action: &str,
    expected_revision: i64,
    now_ms: i64,
) -> Result<serde_json::Value> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let replay: Option<(String, i64, String)> = tx
        .query_row(
            "SELECT grant_id,expected_revision,result_json FROM revoke_receipts WHERE action_id=?1",
            [action],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    if let Some((grant, expected, result)) = replay {
        ensure!(
            grant == id && expected == expected_revision,
            "actionConflict"
        );
        return Ok(serde_json::from_str(&result)?);
    }
    let (revision, revoked): (i64, Option<i64>) = tx
        .query_row(
            "SELECT revision,revoked_ms FROM grant_owner_rows WHERE id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or_else(|| anyhow::anyhow!("grantNotFound"))?;
    ensure!(revision == expected_revision, "staleRevision");
    if revoked.is_none() {
        tx.execute(
            "UPDATE grants SET revoked_ms=?1,revision=revision+1 WHERE id=?2",
            params![now_ms, id],
        )?;
        tx.execute(
            "UPDATE peer_child_decisions SET phase='revoked',revoked_ms=?1
            WHERE child_id=?2 AND phase<>'revoked'",
            params![now_ms, id],
        )?;
    }
    let pending: i64 = tx.query_row(
        "SELECT count(*) FROM (
            SELECT p.peer_id FROM peer_revocations q JOIN peer_grants p ON p.grant_id=q.grant_id JOIN grants g ON g.id=q.grant_id WHERE q.acknowledged_ms IS NULL
                AND (g.id=?1 OR g.parent_id=?1)
            UNION SELECT q.peer_id FROM peer_child_revocations q JOIN peer_child_decisions d USING(child_id) WHERE q.acknowledged_ms IS NULL
                AND (d.child_id=?1 OR d.parent_id=?1))",
        [id],
        |r| r.get(0),
    )?;
    let result = serde_json::json!({"grant":views::detail(&tx,id,now_ms)?.ok_or_else(|| anyhow::anyhow!("grantNotFound"))?,
        "pendingPeerCount":pending});
    tx.execute("INSERT INTO revoke_receipts(action_id,grant_id,expected_revision,result_json) VALUES (?1,?2,?3,?4)",
        params![action,id,expected_revision,serde_json::to_string(&result)?])?;
    tx.commit()?;
    Ok(result)
}

const MIGRATION: &str = include_str!("schema.sql");

pub(crate) fn open(directory: &Path) -> Result<Connection> {
    crate::management::client_tokens::ensure_private_dir(directory)?;
    let mut db = Connection::open(directory.join("mention-grants-v1.sqlite3"))?;
    db.busy_timeout(Duration::from_secs(10))?;
    db.pragma_update(None, "foreign_keys", true)?;
    db.pragma_update(None, "journal_mode", "WAL")?;
    migrate(&mut db)?;
    Ok(db)
}

pub(crate) fn migrate(db: &mut Connection) -> Result<()> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let version: i64 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    const VERSION: i64 = 12;
    match version {
        0 => tx.execute_batch(MIGRATION)?,
        VERSION => return Ok(()),
        1..VERSION => {
            // Private preview databases recorded each section as a separate revision.
            for section in MIGRATION
                .split("\n-- Next private preview revision\n")
                .skip(version as usize)
            {
                tx.execute_batch(section)?;
            }
        }
        _ => bail!("unsupported mention grant store version {version}"),
    }
    tx.pragma_update(None, "user_version", VERSION)?;
    tx.commit()?;
    Ok(())
}

/// First writer stages the input. An exact retry observes its last durable state.
/// The caller must compute the digest from the entire canonical owner request.
pub(crate) fn stage(
    db: &mut Connection,
    session: &str,
    message: &str,
    digest: &str,
) -> Result<String> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute(
        "INSERT INTO submissions(recipient_session,message_id,digest,state)
         VALUES (?1,?2,?3,'pending') ON CONFLICT(recipient_session,message_id) DO NOTHING",
        params![session, message, digest],
    )?;
    let (existing, state): (String, String) = tx.query_row(
        "SELECT digest,state FROM submissions WHERE recipient_session=?1 AND message_id=?2",
        params![session, message],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    ensure!(existing == digest, "actionConflict");
    tx.commit()?;
    Ok(state)
}

/// Look up a current right for a single resource. Federation must additionally
/// check the live peer and parent authority before admitting the operation.
pub(crate) fn eligible(
    db: &Connection,
    recipient: (&str, &str),
    resource: (&str, &str, &str, i64),
    right: i64,
    now_ms: i64,
) -> Result<bool> {
    ensure!(matches!(right, 1 | 2 | 4 | 8), "invalid right");
    let (host, kind, id, version) = resource;
    let hit = db
        .query_row(
            "SELECT 1 FROM effective_grants g WHERE recipient_host=?1 AND recipient_session=?2
         AND resource_host=?3 AND resource_kind=?4 AND resource_id=?5 AND version=?6
         AND (rights & ?7)=?7 AND revoked_ms IS NULL AND (expires_ms IS NULL OR expires_ms>?8)
         AND (parent_id IS NULL OR EXISTS (SELECT 1 FROM effective_grants p WHERE p.id=g.parent_id
             AND p.revoked_ms IS NULL AND (p.expires_ms IS NULL OR p.expires_ms>?8))) LIMIT 1",
            params![
                recipient.0,
                recipient.1,
                host,
                kind,
                id,
                version,
                right,
                now_ms
            ],
            |_| Ok(()),
        )
        .optional()?;
    Ok(hit.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_remote_commit_rolls_back_every_root_and_the_dispatch_marker() {
        let mut db = Connection::open_in_memory().unwrap();
        migrate(&mut db).unwrap();
        let recipient = wire::Agent {
            host_id: "local".into(),
            session_id: "s".into(),
        };
        let envelope = serde_json::from_value(serde_json::json!({
            "version":1,"items":[
                {"intent":{"recipient":recipient,"chipId":"first","rights":["see"],"duration":"7d",
                 "resource":{"kind":"agent","agent":{"hostId":"local","sessionId":"t"}}}},
                {"preparationId":"prep","intent":{"recipient":recipient,"chipId":"second","rights":["see"],"duration":"7d",
                 "resource":{"kind":"agent","agent":{"hostId":"remote","sessionId":"t"}}}}]
        })).unwrap();
        delivery::reserve(
            &mut db,
            "s",
            "m",
            "digest",
            &serde_json::json!({"dispatchArmed":false,"dispatchId":"token"}),
        )
        .unwrap();
        let error = release_submission(&mut db, &recipient, "m", "digest", "token", &envelope, 100)
            .unwrap_err();
        assert_eq!(error.to_string(), "peerUnavailable");
        assert!(receipt(&db, "s", "m")
            .unwrap()
            .unwrap()
            .grant_ids
            .is_empty());
        let armed: bool = db
            .query_row(
                "SELECT json_extract(payload_json,'$.dispatchArmed') FROM submission_delivery",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!armed);
    }

    #[test]
    fn release_precedes_dispatch_and_settlement_keeps_or_revokes_the_same_roots() {
        let recipient = wire::Agent {
            host_id: "host".into(),
            session_id: "alice".into(),
        };
        let envelope = serde_json::from_value(serde_json::json!({
            "version":1,"items":[{"intent":{"chipId":"chip","recipient":recipient,
                "resource":{"kind":"agent","agent":{"hostId":"host","sessionId":"bob"}},
                "rights":["see"],"duration":"untilRevoked"}}]
        }))
        .unwrap();
        for success in [false, true] {
            let mut db = Connection::open_in_memory().unwrap();
            migrate(&mut db).unwrap();
            delivery::reserve(
                &mut db,
                "alice",
                "m",
                "digest",
                &serde_json::json!({"dispatchArmed":false,"dispatchId":"token"}),
            )
            .unwrap();
            assert!(release_submission(
                &mut db, &recipient, "m", "digest", "other", &envelope, 100
            )
            .is_err());
            assert!(receipt(&db, "alice", "m")
                .unwrap()
                .unwrap()
                .grant_ids
                .is_empty());
            release_submission(&mut db, &recipient, "m", "digest", "token", &envelope, 100)
                .unwrap();
            let ids = receipt(&db, "alice", "m").unwrap().unwrap().grant_ids;
            assert_eq!(ids.len(), 1);
            assert!(
                !eligible(&db, ("host", "alice"), ("host", "agent", "bob", 0), 1, 101).unwrap()
            );
            if success {
                finalize_submission(
                    &mut db,
                    &recipient,
                    "m",
                    "digest",
                    &envelope,
                    serde_json::json!({}),
                    102,
                )
                .unwrap();
            } else {
                delivery::fail(&mut db, "alice", "m", "session_offline").unwrap();
            }
            assert_eq!(
                receipt(&db, "alice", "m").unwrap().unwrap().grant_ids,
                if success { ids } else { Vec::new() }
            );
            assert_eq!(
                eligible(&db, ("host", "alice"), ("host", "agent", "bob", 0), 1, 103).unwrap(),
                success
            );
        }
    }

    #[test]
    fn accepted_retry_after_revoke_preserves_receipt_without_regranting() {
        let mut db = Connection::open_in_memory().unwrap();
        migrate(&mut db).unwrap();
        let recipient = wire::Agent {
            host_id: "host".into(),
            session_id: "alice".into(),
        };
        let envelope = serde_json::from_value(serde_json::json!({
            "version":1,"items":[{"intent":{"chipId":"chip","recipient":recipient,
                "resource":{"kind":"agent","agent":{"hostId":"host","sessionId":"bob"}},
                "rights":["see"],"duration":"untilRevoked"}}]
        }))
        .unwrap();
        stage(&mut db, "alice", "m", "digest").unwrap();
        let accepted = accept_local(&mut db, &recipient, "m", "digest", &envelope, 100).unwrap();
        assert_eq!(accepted.grant_ids.len(), 1);
        let can_see = |db: &Connection| {
            eligible(db, ("host", "alice"), ("host", "agent", "bob", 0), 1, 100).unwrap()
        };
        assert!(can_see(&db));
        let revoked = revoke(&mut db, &accepted.grant_ids[0], "action", 1, 101).unwrap();
        assert_eq!(revoked["grant"]["revision"], 2);
        assert_eq!(
            revoke(&mut db, &accepted.grant_ids[0], "action", 1, 102).unwrap(),
            revoked
        );
        assert!(revoke(&mut db, &accepted.grant_ids[0], "action", 2, 102).is_err());
        assert_eq!(
            accept_local(&mut db, &recipient, "m", "digest", &envelope, 102).unwrap(),
            accepted
        );
        assert!(!can_see(&db));
        assert!(accept_local(&mut db, &recipient, "m", "changed", &envelope, 103).is_err());
    }

    #[test]
    fn migration_and_stage_are_replayable() {
        let mut db = Connection::open_in_memory().unwrap();
        migrate(&mut db).unwrap();
        assert_eq!(stage(&mut db, "a", "message", "digest").unwrap(), "pending");
        migrate(&mut db).unwrap();
        assert_eq!(stage(&mut db, "a", "message", "digest").unwrap(), "pending");
        assert!(stage(&mut db, "a", "message", "changed").is_err());
    }

    #[test]
    fn child_rights_are_pinned_and_revoked_with_parent() {
        let mut db = Connection::open_in_memory().unwrap();
        migrate(&mut db).unwrap();
        db.execute_batch(
            "INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,
            resource_host,resource_kind,resource_id,version,rights,message_id,created_ms,expires_ms)
            VALUES ('root','a','a','director','b','artifact','forecast',4,8,'m',1,10)",
        )
        .unwrap();
        let child = "INSERT INTO grants(id,parent_id,issuer_host,issuer_session,issuer_project,
            recipient_host,recipient_session,resource_host,resource_kind,resource_id,version,
            rights,message_id,created_ms,expires_ms)
            VALUES (?1,?2,'a',?3,'project','a',?4,'b','artifact','forecast',?5,8,'m',2,?6)";
        assert!(db
            .execute(child, params!["c", "root", "director", "member", 5, 9])
            .is_err());
        assert!(db
            .execute(
                child,
                params!["c", "root", "director", "member", 4, None::<i64>]
            )
            .is_err());
        db.execute(child, params!["c", "root", "director", "member", 4, 9])
            .unwrap();
        assert!(db
            .execute(child, params!["g", "c", "member", "other", 4, 8])
            .is_err());
        let can_read = |now| {
            eligible(
                &db,
                ("a", "member"),
                ("b", "artifact", "forecast", 4),
                8,
                now,
            )
            .unwrap()
        };
        assert!(can_read(3));
        assert!(!can_read(9));
        db.execute(
            "UPDATE grants SET revoked_ms=4,revision=revision+1 WHERE id='root'",
            [],
        )
        .unwrap();
        assert!(!can_read(4));
        assert_eq!(
            db.query_row("SELECT revision FROM grants WHERE id='c'", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            2
        );
    }
}

#[cfg(test)]
#[test]
fn mention_grants_migration_digest_is_pinned_to_lf() {
    use sha2::{Digest, Sha256};
    assert!(!MIGRATION.contains('\r'));
    assert_eq!(
        format!("{:x}", Sha256::digest(MIGRATION.as_bytes())),
        "73a41214fcafcd9b549f56cd7b162a25343170d19e5ebfa009ca42caf222aaf4"
    );
}

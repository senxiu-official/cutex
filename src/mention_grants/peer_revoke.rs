//! Durable, pairing-bound revocation delivery.
use crate::peers::store::{Peer, Store};
use anyhow::{ensure, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Tombstone {
    grant_id: String,
    digest: String,
    revision: i64,
}

pub(crate) fn receive(db: &mut Connection, peer: &Peer, req: Tombstone, now: i64) -> Result<Value> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let record: Option<(i64,Option<i64>)> = tx.query_row("SELECT g.revision,g.revoked_ms FROM grants g JOIN peer_grants p ON p.grant_id=g.id WHERE p.peer_id=?1
        AND p.peer_created_at=?2 AND p.digest=?3 AND g.id=?4",
        params![peer.peer_id,peer.created_at,req.digest,req.grant_id], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    let Some((revision, revoked)) = record else {
        ensure!(req.revision == 2, "staleRevision");
        let changed = tx.execute("UPDATE peer_preparations SET state='revoked' WHERE grant_id=?1 AND digest=?2 AND peer_id=?3
            AND peer_created_at=?4 AND state IN ('prepared','revoked')",
            params![req.grant_id,req.digest,peer.peer_id,peer.created_at])?;
        if changed > 0 {
            tx.commit()?;
            return Ok(json!({"grantId":req.grant_id,"revision":req.revision}));
        }
        // A peer may revoke its root while its commit response is in flight.
        // Keep its tombstone in the outbox until this submission is settled.
        let pending: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM outgoing_peer_preparations o JOIN submissions s USING(recipient_session,message_id)
            WHERE o.peer_id=?1 AND o.peer_created_at=?2 AND o.digest=?3 AND s.state='pending')",
            params![peer.peer_id,peer.created_at,req.digest],|row|row.get(0))?;
        ensure!(!pending, "receiptPending");
        anyhow::bail!("grantNotFound");
    };
    if revoked.is_none() {
        ensure!(
            revision.checked_add(1) == Some(req.revision),
            "staleRevision"
        );
        tx.execute(
            "UPDATE grants SET revoked_ms=?1,revision=?2 WHERE id=?3",
            params![now, req.revision, req.grant_id],
        )?;
    } else {
        ensure!(revision == req.revision, "staleRevision");
    }
    tx.execute("UPDATE peer_revocations SET acknowledged_ms=COALESCE(acknowledged_ms,?1) WHERE grant_id=?2 AND revision=?3",params![now,req.grant_id,req.revision])?;
    tx.execute(
        "UPDATE peer_preparations SET state='revoked' WHERE grant_id=?1",
        [&req.grant_id],
    )?;
    tx.commit()?;
    Ok(json!({"grantId":req.grant_id,"revision":req.revision}))
}

pub(crate) fn abort(
    db: &mut Connection,
    peer: &Peer,
    req: super::peer::Commit,
    now: i64,
) -> Result<Value> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let grant: Option<String> = tx
        .query_row(
            "SELECT grant_id FROM peer_preparations WHERE id=?1
                AND peer_id=?2 AND peer_created_at=?3 AND message_id=?4 AND digest=?5",
            params![
                req.preparation_id,
                peer.peer_id,
                peer.created_at,
                req.message_id,
                req.digest
            ],
            |r| r.get(0),
        )
        .optional()?;
    // A missing matching preparation is already unable to commit this request.
    if let Some(id) = grant {
        tx.execute(
            "UPDATE peer_preparations SET state='revoked' WHERE id=?1",
            [&req.preparation_id],
        )?;
        tx.execute("UPDATE grants SET revoked_ms=?1,revision=revision+1 WHERE id=?2 AND revoked_ms IS NULL",params![now,id])?;
        tx.execute("UPDATE peer_revocations SET acknowledged_ms=COALESCE(acknowledged_ms,?1) WHERE grant_id=?2",params![now,id])?;
    }
    tx.commit()?;
    Ok(json!({"preparationId":req.preparation_id,"digest":req.digest,"aborted":true}))
}

fn flush_failed_preparation(db: &Connection, store: &Store, peer_id: &str, now: i64) -> Result<()> {
    let peer = store.get(peer_id)?;
    let row:Option<(String,String,String,String)>=db.query_row("SELECT o.preparation_id,o.digest,o.message_id,o.peer_created_at
        FROM outgoing_peer_preparations o JOIN submissions s USING(recipient_session,message_id)
        WHERE o.peer_id=?1 AND o.peer_created_at=?3 AND o.aborted_ms IS NULL AND o.retry_after_ms<=?2 AND s.state='failed'
        AND NOT EXISTS(SELECT 1 FROM peer_commit_receipts r WHERE r.recipient_session=o.recipient_session
            AND r.message_id=o.message_id AND r.chip_id=o.chip_id)
        ORDER BY o.retry_after_ms,o.preparation_id LIMIT 1",params![peer_id,now,peer.created_at],
        |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let Some((prep, digest, message, epoch)) = row else {
        return Ok(());
    };
    db.execute("UPDATE outgoing_peer_preparations SET retry_after_ms=?1 WHERE peer_id=?2 AND peer_created_at=?3 AND preparation_id=?4",
        params![now+30_000,peer_id,epoch,prep])?;
    ensure!(peer.created_at == epoch, "peerPolicyDenied");
    let result = crate::peers::client::call(
        store,
        &peer,
        "POST",
        "/peer/v1/mention-grants/abort",
        Some(&json!({"preparationId":prep,"digest":digest,"messageId":message})),
    )?;
    ensure!(
        result["aborted"] == true && result["preparationId"] == prep && result["digest"] == digest,
        "peerPolicyDenied"
    );
    db.execute("UPDATE outgoing_peer_preparations SET aborted_ms=?1 WHERE peer_id=?2 AND peer_created_at=?3 AND preparation_id=?4",
        params![now,peer_id,epoch,prep])?;
    Ok(())
}

pub(super) fn tombstone_response(response: crate::peers::Result<Value>) -> Result<Option<Value>> {
    match response {
        Ok(value) => Ok(Some(value)),
        Err(error)
            if matches!(
                (error.status, error.code.as_str()),
                (404, "grantNotFound") | (409, "staleRevision")
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn flush(store: &Store, peer_id: &str) -> Result<()> {
    let dir = crate::config::paths::runtime_dir()?.join("mention-grants");
    let path = dir.join("mention-grants-v1.sqlite3");
    if !path.is_file() {
        return Ok(());
    }
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    let now = chrono::Utc::now().timestamp_millis();
    let peer = store.get(peer_id)?;
    let child_result = super::peer_child::flush_revoke(&db, store, peer_id, now);
    let abort_result = flush_failed_preparation(&db, store, peer_id, now).and(child_result);
    let row: Option<(Tombstone, String, bool)> = db
        .query_row(
            "SELECT grant_id,digest,revision,peer_created_at,compensation
        FROM pending_peer_revocations WHERE peer_id=?1 AND retry_after_ms<=?2 AND peer_created_at=?3
        ORDER BY retry_after_ms,grant_id LIMIT 1",
            params![peer_id, now, peer.created_at],
            |r| {
                Ok((
                    Tombstone {
                        grant_id: r.get(0)?,
                        digest: r.get(1)?,
                        revision: r.get(2)?,
                    },
                    r.get(3)?,
                    r.get(4)?,
                ))
            },
        )
        .optional()?;
    let Some((request, epoch, compensation)) = row else {
        return abort_result;
    };
    ensure!(peer.created_at == epoch, "peerPolicyDenied");
    db.execute(
        if compensation {
            "UPDATE peer_compensations SET retry_after_ms=?1 WHERE grant_id=?2 AND ?3=2"
        } else {
            "UPDATE peer_revocations SET retry_after_ms=?1 WHERE grant_id=?2 AND revision=?3"
        },
        params![now + 30_000, request.grant_id, request.revision],
    )?;
    let response = crate::peers::client::call(
        store,
        &peer,
        "POST",
        "/peer/v1/mention-grants/revoke",
        Some(&serde_json::to_value(&request)?),
    );
    if let Some(reply) = tombstone_response(response)? {
        ensure!(
            reply["grantId"] == request.grant_id && reply["revision"] == request.revision,
            "peerPolicyDenied"
        );
    }
    db.execute(
        if compensation {
            "UPDATE peer_compensations SET acknowledged_ms=?1 WHERE grant_id=?2 AND ?3=2"
        } else {
            "UPDATE peer_revocations SET acknowledged_ms=?1 WHERE grant_id=?2 AND revision=?3"
        },
        params![now, request.grant_id, request.revision],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mention_grants_early_tombstone_waits_for_the_inflight_recipient() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        crate::mention_grants::migrate(&mut db)?;
        let peer = crate::peers::tests::peer();
        db.execute("INSERT INTO submissions VALUES('agent','m','submit-digest','pending')",[])?;
        db.execute("INSERT INTO outgoing_peer_preparations(peer_id,peer_created_at,preparation_id,recipient_session,message_id,chip_id,digest)
            VALUES(?1,?2,'prep','agent','m','c','item-digest')", params![peer.peer_id,peer.created_at])?;
        let request=|| Tombstone { grant_id:"g".into(), digest:"item-digest".into(), revision:2 };
        assert_eq!(receive(&mut db,&peer,request(),1).unwrap_err().to_string(),"receiptPending");
        db.execute("UPDATE submissions SET state='failed' WHERE message_id='m'",[])?;
        assert_eq!(receive(&mut db,&peer,request(),2).unwrap_err().to_string(),"grantNotFound");
        Ok(())
    }

    #[test]
    fn compensation_before_commit_is_bound_to_the_preparation() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        crate::mention_grants::migrate(&mut db)?;
        let peer = crate::peers::tests::peer();
        db.execute("INSERT INTO peer_preparations VALUES ('prep',?1,?2,1,'a','m','digest','{}',1,10,'prepared','grant')",
            params![peer.peer_id,peer.created_at])?;
        let req = |digest: &str| super::super::peer::Commit {
            preparation_id: "prep".into(),
            message_id: "m".into(),
            digest: digest.into(),
        };
        let state = |db: &Connection| {
            db.query_row("SELECT state FROM peer_preparations", [], |r| {
                r.get::<_, String>(0)
            })
        };
        abort(&mut db, &peer, req("other"), 2)?;
        assert_eq!(state(&db)?, "prepared");
        abort(&mut db, &peer, req("digest"), 3)?;
        abort(&mut db, &peer, req("digest"), 4)?;
        assert_eq!(state(&db)?, "revoked");
        Ok(())
    }

    #[test]
    fn tombstone_requires_matching_pair_digest_and_revision_and_replays() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        crate::mention_grants::migrate(&mut db)?;
        let peer = crate::peers::tests::peer();
        db.execute("INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,resource_host,resource_kind,resource_id,version,rights,message_id,created_ms)
            VALUES ('g','a','b','s','a','artifact','af',1,8,'m',1)",[])?;
        db.execute(
            "INSERT INTO peer_grants VALUES ('g',?1,?2,1,'resource','d',1)",
            params![peer.peer_id, peer.created_at],
        )?;
        let req = |digest: &str, revision| Tombstone {
            grant_id: "g".into(),
            digest: digest.into(),
            revision,
        };
        assert!(receive(&mut db, &peer, req("wrong", 2), 10).is_err());
        assert!(receive(&mut db, &peer, req("d", 3), 10).is_err());
        let mut other = peer.clone();
        other.created_at.push('x');
        assert!(receive(&mut db, &other, req("d", 2), 10).is_err());
        receive(&mut db, &peer, req("d", 2), 10)?;
        receive(&mut db, &peer, req("d", 2), 20)?;
        let state:(i64,i64,i64)=db.query_row("SELECT g.revoked_ms,g.revision,q.acknowledged_ms FROM grants g JOIN peer_revocations q ON g.id=q.grant_id",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        assert_eq!(state, (10, 2, 10));
        Ok(())
    }
}

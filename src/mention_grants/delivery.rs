//! Owner input recovery journal. A dispatch reservation survives a daemon
//! restart and binds retries to the exact input and its normalized grant intents.
use anyhow::{ensure, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::Value;

pub(crate) enum Reservation {
    New,
    Pending,
    Finished(Value),
}

pub(crate) fn reserve(
    db: &mut Connection,
    session: &str,
    message: &str,
    digest: &str,
    payload: &Value,
) -> Result<Reservation> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let inserted = tx.execute(
        "INSERT INTO submissions(recipient_session,message_id,digest,state)
        VALUES (?1,?2,?3,'pending') ON CONFLICT(recipient_session,message_id) DO NOTHING",
        params![session, message, digest],
    )?;
    let result = if inserted == 1 {
        tx.execute(
            "INSERT INTO submission_delivery(recipient_session,message_id,payload_json)
            VALUES (?1,?2,?3)",
            params![session, message, serde_json::to_string(payload)?],
        )?;
        Reservation::New
    } else {
        let (stored, outcome): (String, Option<String>) = tx
            .query_row(
                "SELECT s.digest,d.outcome_json FROM submissions s JOIN submission_delivery d USING(recipient_session,message_id) WHERE s.recipient_session=?1
                    AND s.message_id=?2",
                params![session, message],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or_else(|| anyhow::anyhow!("actionConflict"))?;
        ensure!(stored == digest, "actionConflict");
        match outcome {
            Some(json) => Reservation::Finished(serde_json::from_str(&json)?),
            None => Reservation::Pending,
        }
    };
    tx.commit()?;
    Ok(result)
}

pub(crate) fn complete(
    tx: &rusqlite::Transaction<'_>,
    session: &str,
    message: &str,
    result: &Value,
) -> Result<()> {
    let written = tx.execute(
        "UPDATE submission_delivery SET outcome_json=?3,payload_json='null'
        WHERE recipient_session=?1 AND message_id=?2 AND outcome_json IS NULL",
        params![session, message, serde_json::to_string(result)?],
    )?;
    ensure!(written == 1, "delivery already finalized or missing");
    Ok(())
}

pub(crate) fn fail(db: &mut Connection, session: &str, message: &str, code: &str) -> Result<()> {
    fail_item(db, session, message, code, None, None)
}

pub(crate) fn fail_item(
    db: &mut Connection,
    session: &str,
    message: &str,
    code: &str,
    chip: Option<&str>,
    details: Option<&Value>,
) -> Result<()> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let stored: Option<String> = tx.query_row(
        "SELECT outcome_json FROM submission_delivery WHERE recipient_session=?1 AND message_id=?2",
        params![session, message],
        |row| row.get(0),
    )?;
    if let Some(stored) = stored {
        let outcome: Value = serde_json::from_str(&stored)?;
        ensure!(
            outcome["mentionGrantFailure"] == code,
            "conflicting submission outcome"
        );
        return Ok(());
    }
    ensure!(
        tx.execute(
            "UPDATE submissions SET state='failed' WHERE recipient_session=?1
        AND message_id=?2 AND state='pending'",
            params![session, message]
        )? == 1,
        "not pending"
    );
    tx.execute(
        "UPDATE grants SET revoked_ms=?3, revision=revision+1 WHERE recipient_session=?1
         AND message_id=?2 AND parent_id IS NULL AND revoked_ms IS NULL AND
         (recipient_host=resource_host OR EXISTS(SELECT 1 FROM peer_grants p WHERE
         p.grant_id=grants.id AND p.side='recipient')) AND EXISTS(SELECT 1 FROM
         submission_delivery WHERE recipient_session=?1 AND message_id=?2
         AND json_extract(payload_json,'$.rootsReleased')=1)",
        params![session, message, chrono::Utc::now().timestamp_millis()],
    )?;
    // Mirrored roots already have a durable revocation in the regular peer outbox.
    tx.execute(
        "DELETE FROM peer_compensations WHERE grant_id IN (SELECT r.grant_id FROM
         peer_commit_receipts r JOIN peer_revocations q USING(grant_id)
         WHERE r.recipient_session=?1 AND r.message_id=?2)",
        params![session, message],
    )?;
    let mut outcome = serde_json::json!({"mentionGrantFailure":code, "messageId":message});
    if let Some(chip) = chip {
        outcome["chipId"] = Value::from(chip);
    }
    if let Some(details) = details {
        outcome["details"] = details.clone();
    }
    complete(&tx, session, message, &outcome)?;
    tx.commit()?;
    Ok(())
}

pub(crate) fn withdraw_owner_input(session: &str, message: &str) -> Result<()> {
    let dir = crate::config::paths::runtime_dir()?.join("mention-grants");
    if !dir.join("mention-grants-v1.sqlite3").try_exists()? {
        return Ok(());
    }
    withdraw_in(&mut super::open(&dir)?, session, message)
}

fn withdraw_in(db: &mut Connection, session: &str, message: &str) -> Result<()> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute("UPDATE grants SET revoked_ms=?3,revision=revision+1
        WHERE parent_id IS NULL AND recipient_session=?1 AND message_id=?2 AND revoked_ms IS NULL
        AND (recipient_host=resource_host OR EXISTS(SELECT 1 FROM peer_grants p WHERE p.grant_id=grants.id AND p.side='recipient'))
        AND EXISTS(SELECT 1 FROM submissions WHERE recipient_session=?1 AND message_id=?2)",
        params![session,message,chrono::Utc::now().timestamp_millis()])?;
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn mention_grants_disposal_revokes_only_the_owner_input_roots_and_children() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        crate::mention_grants::migrate(&mut db)?;
        for message in ["discarded", "kept"] {
            db.execute(
                "INSERT INTO submissions VALUES('agent',?1,'digest','accepted')",
                [message],
            )?;
            db.execute("INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,resource_host,resource_kind,resource_id,version,rights,message_id,created_ms)
                VALUES(?1,'host','host','agent','host','agent','target',0,1,?1,1)",[message])?;
        }
        db.execute("INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,resource_host,resource_kind,resource_id,version,rights,message_id,parent_id,created_ms,issuer_session,issuer_project)
            VALUES('child','host','host','other','host','agent','target',0,1,'child-message','discarded',2,'agent','project')",[])?;
        for _ in 0..2 {
            withdraw_in(&mut db, "agent", "discarded")?;
        }
        for (id, revoked) in [("discarded", true), ("child", true), ("kept", false)] {
            let actual: bool = db.query_row(
                "SELECT revoked_ms IS NOT NULL FROM grants WHERE id=?1",
                [id],
                |r| r.get(0),
            )?;
            assert_eq!(actual, revoked, "{id}");
        }
        Ok(())
    }

    #[test]
    fn reservations_are_atomic_and_replay_only_the_original_result() {
        let mut db = Connection::open_in_memory().unwrap();
        crate::mention_grants::migrate(&mut db).unwrap();
        let input = json!({"input":["private input"]});
        assert!(matches!(
            reserve(&mut db, "s", "m", "a", &input).unwrap(),
            Reservation::New
        ));
        assert!(matches!(
            reserve(&mut db, "s", "m", "a", &input).unwrap(),
            Reservation::Pending
        ));
        assert!(reserve(&mut db, "s", "m", "b", &input).is_err());
        let tx = db.transaction().unwrap();
        complete(&tx, "s", "m", &json!({"disposition":"queued"})).unwrap();
        tx.commit().unwrap();
        assert!(
            matches!(reserve(&mut db,"s","m","a",&input).unwrap(),Reservation::Finished(r) if r["disposition"]=="queued")
        );
        assert_eq!(
            db.query_row("SELECT payload_json FROM submission_delivery", [], |r| {
                r.get::<_, String>(0)
            })
            .unwrap(),
            "null"
        );
    }
}

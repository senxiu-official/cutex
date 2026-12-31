//! Standalone owner grants and their immutable batch receipts.
use super::wire::BatchItem;
use anyhow::{ensure, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::{json, Value};

const ORIGIN_PREFIX: &str = "mention-batch:";

pub(crate) fn is_origin(value: &str) -> bool {
    value
        .strip_prefix(ORIGIN_PREFIX)
        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
}

pub(crate) struct Repository<'a>(&'a mut Connection);

impl<'a> Repository<'a> {
    pub(crate) fn new(db: &'a mut Connection) -> Self {
        Self(db)
    }

    pub(crate) fn replay(&self, action: &str, digest: &str) -> Result<Option<Value>> {
        replay(self.0, action, digest)
    }

    pub(crate) fn issue(&mut self, args: Issue<'_>) -> Result<Value> {
        issue(self.0, args)
    }
}

fn replay(db: &Connection, action: &str, digest: &str) -> Result<Option<Value>> {
    let exists = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='batch_receipts')",
        [],
        |row| row.get::<_, bool>(0),
    )?;
    if !exists {
        return Ok(None);
    }
    let saved = db
        .query_row(
            "SELECT digest,body FROM batch_receipts WHERE action_id=?1",
            [action],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?;
    let Some((stored_digest, body)) = saved else {
        return Ok(None);
    };
    ensure!(stored_digest == digest, "actionConflict");
    Ok(Some(serde_json::from_str(&body)?))
}

pub(crate) struct Issue<'a> {
    pub action: &'a str,
    pub digest: &'a str,
    pub items: &'a [BatchItem],
    pub rights: i64,
    pub now_ms: i64,
    pub expires_ms: Option<i64>,
}

fn issue(db: &mut Connection, args: Issue<'_>) -> Result<Value> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if let Some(saved) = replay(&tx, args.action, args.digest)? {
        return Ok(saved);
    }
    // Add the optional receipt table without changing the grant schema version.
    // The previous daemon can still read and revoke these ordinary grant rows.
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS batch_receipts (
        action_id TEXT PRIMARY KEY NOT NULL, digest TEXT NOT NULL, body TEXT NOT NULL
    )",
    )?;
    let batch_id = format!("{ORIGIN_PREFIX}{}", uuid::Uuid::new_v4());
    let mut items = Vec::with_capacity(args.items.len());
    for item in args.items {
        let id = super::insert_local_root(
            &tx,
            &item.recipient,
            &item.resource,
            args.rights,
            &batch_id,
            args.now_ms,
            args.expires_ms,
        )?;
        items.push(json!({"recipient":item.recipient,"resource":item.resource,"grantId":id,"state":"active"}));
    }
    let result = json!({"actionId":args.action,"batchId":batch_id,"items":items});
    tx.execute(
        "INSERT INTO batch_receipts(action_id,digest,body) VALUES (?1,?2,?3)",
        params![args.action, args.digest, result.to_string()],
    )?;
    tx.commit()?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mention_grants::wire::{Agent, Resource};

    #[test]
    fn batch_rolls_back_every_grant_when_insert_fails_and_replays_committed_receipt() -> Result<()>
    {
        let mut db = Connection::open_in_memory()?;
        super::super::migrate(&mut db)?;
        let agent = |host: &str, session: &str| Agent {
            host_id: host.into(),
            session_id: session.into(),
        };
        let resource = Resource::Agent {
            agent: agent("local", "resource"),
        };
        let item = |recipient: Agent| BatchItem {
            recipient,
            resource: resource.clone(),
        };
        let apply = |db: &mut Connection, items: &[BatchItem], digest: &str| {
            issue(
                db,
                Issue {
                    action: "same-action",
                    digest,
                    items,
                    rights: 3,
                    now_ms: 100,
                    expires_ms: None,
                },
            )
        };
        let first = agent("local", "first");
        assert!(apply(
            &mut db,
            &[item(first.clone()), item(agent("foreign", "second"))],
            "one"
        )
        .is_err());
        assert_eq!(
            db.query_row("SELECT count(*) FROM grants", [], |row| row
                .get::<_, u32>(0))?,
            0
        );
        assert!(replay(&db, "same-action", "one")?.is_none());
        let good = [item(first), item(agent("local", "second"))];
        let receipt = apply(&mut db, &good, "one")?;
        assert_eq!(receipt, apply(&mut db, &good, "one")?);
        assert_eq!(
            apply(&mut db, &good, "different").unwrap_err().to_string(),
            "actionConflict"
        );
        assert_eq!(
            db.query_row("SELECT count(*) FROM grants", [], |row| row
                .get::<_, u32>(0))?,
            2
        );
        assert_eq!(
            db.query_row("SELECT count(*) FROM submissions", [], |row| row
                .get::<_, u32>(0))?,
            0
        );
        Ok(())
    }
}

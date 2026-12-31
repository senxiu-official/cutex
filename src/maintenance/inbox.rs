//! The inbox lives beside the maintenance journal, outside the restored home.

use std::{path::Path, time::Duration};

use anyhow::ensure;
use chrono::{TimeDelta, Utc};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::{Operation, Phase, SessionStatus, Store, Timestamp};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Source {
    OwnerInput,
    DelegationWrite,
    DelegationResult,
    AgentMessage,
    OtherNotice,
    Alarm,
    Schedule,
    TemplateSchedule,
    Quota,
    QuotaContinuation,
    OperationNotice,
    JobCompletion,
    FinalReply,
}

impl Source {
    fn priority(self) -> u8 {
        match self {
            Self::OwnerInput => 0,
            Self::DelegationWrite | Self::DelegationResult => 1,
            _ => 2,
        }
    }

    pub(crate) fn publishes_without_runtime(self) -> bool {
        matches!(self, Self::FinalReply | Self::DelegationWrite)
    }

    fn has_independent_retry(self) -> bool {
        matches!(
            self,
            Self::Alarm
                | Self::JobCompletion
                | Self::Schedule
                | Self::TemplateSchedule
                | Self::OperationNotice
                | Self::Quota
                | Self::QuotaContinuation
                | Self::AgentMessage
                | Self::OtherNotice
                | Self::DelegationResult
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AccountWindow {
    pub account_id: String,
    pub window_id: String,
    pub reset_at: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Input {
    pub source: Source,
    pub event_id: String,
    pub recipient: String,
    pub created_at: Timestamp,
    pub due_at: Option<Timestamp>,
    pub quota_window: Option<AccountWindow>,
    pub payload: Value,
}

impl Input {
    /// Presentation only; the source payload, receipt and ID remain stable.
    pub(crate) fn delay_minutes(&self, op: &Operation, now: Timestamp) -> Option<i64> {
        if matches!(
            self.source,
            Source::OwnerInput
                | Source::DelegationWrite
                | Source::DelegationResult
                | Source::AgentMessage
                | Source::QuotaContinuation
                | Source::FinalReply
        ) {
            return None;
        }
        let original = self.due_at.unwrap_or(self.created_at);
        let elapsed = now - original;
        (original >= op.started_at
            && op.finished_at.is_none_or(|end| original <= end)
            && elapsed > TimeDelta::seconds(60))
        .then_some((elapsed.num_milliseconds() + 30_000) / 60_000)
    }

    pub(crate) fn expired_quota(&self, now: Timestamp) -> bool {
        self.source == Source::Quota
            && self
                .quota_window
                .as_ref()
                .is_some_and(|window| now >= window.reset_at)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Item {
    pub ordinal: i64,
    pub operation_id: Uuid,
    pub input: Input,
}

pub(crate) struct Claim {
    pub item: Item,
    pub id: Uuid,
    pub generation: u64,
}

pub(crate) struct Handoff {
    pub item: Item,
    pub claim_id: Option<String>,
    /// Native may already have consumed this head, even without a local receipt.
    pub was_dispatched: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Settlement {
    Delivered,
    ExpiredDuringMaintenance,
    Transferred,
    ConfirmedNoWrite,
    OutcomeUnknown,
}

const SCHEMA_VERSION: i64 = 2;
const CREATE_INBOX: &str = "CREATE TABLE IF NOT EXISTS inbox (
             ordinal INTEGER PRIMARY KEY,
             operation_id TEXT NOT NULL,
             source TEXT NOT NULL,
             event_id TEXT NOT NULL,
             recipient TEXT NOT NULL,
             admitted_ms INTEGER NOT NULL,
             not_before_ms INTEGER NOT NULL DEFAULT 0,
             priority INTEGER NOT NULL,
             payload BLOB NOT NULL,
             state TEXT NOT NULL DEFAULT 'held',
             generation TEXT,
             claim_id TEXT,
             UNIQUE (operation_id, source, event_id, recipient)
         );";

fn open(path: &Path) -> anyhow::Result<Connection> {
    let mut db = Connection::open(path)?;
    db.busy_timeout(Duration::from_secs(2))?;
    db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")?;
    let version: i64 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version != SCHEMA_VERSION {
        migrate(&mut db)?;
    }
    Ok(db)
}

fn migrate(db: &mut Connection) -> anyhow::Result<()> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let version: i64 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version == SCHEMA_VERSION {
        return Ok(());
    }
    ensure!(
        matches!(version, 0 | 1),
        "unsupported maintenance inbox schema version {version}"
    );
    let legacy: bool = version == 0 && tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox')",
        [],
        |row| row.get(0),
    )?;
    if legacy {
        tx.execute_batch("ALTER TABLE inbox RENAME TO inbox_before_epochs;")?;
    }
    tx.execute_batch(CREATE_INBOX)?;
    if legacy {
        tx.execute_batch(
            "INSERT INTO inbox
             SELECT ordinal,operation_id,source,event_id,recipient,admitted_ms,not_before_ms,
                    priority,payload,state,generation,claim_id FROM inbox_before_epochs;
             DROP TABLE inbox_before_epochs;",
        )?;
    }
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS maintenance_recipient_head
             ON inbox(operation_id, recipient, ordinal)
             WHERE state IN ('held', 'dispatching', 'uncertain');
         CREATE INDEX IF NOT EXISTS maintenance_source_receipts
             ON inbox(source, event_id, recipient, ordinal);
         CREATE INDEX IF NOT EXISTS maintenance_ordinary_completion
             ON inbox(ordinal) WHERE state='ordinary-pending';
         CREATE TABLE IF NOT EXISTS release_clock (
             operation_id TEXT PRIMARY KEY,
             next_dispatch_ms INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS publication_checkpoints (
             claim_id TEXT PRIMARY KEY,
             checkpoint BLOB NOT NULL
         );",
    )?;
    tx.execute_batch("ALTER TABLE inbox ADD COLUMN ordinary_attempts INTEGER NOT NULL DEFAULT 0;")?;
    tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    tx.commit()?;
    Ok(())
}

impl Store {
    fn decode_input(&self, db: &Connection, operation: Uuid, ordinal: i64, payload: &[u8]) -> anyhow::Result<Option<Input>> {
        match serde_json::from_slice(payload) {
            Ok(input) => Ok(Some(input)),
            Err(error) => {
                self.quarantine_row(db, operation, ordinal, &error)?;
                Ok(None)
            }
        }
    }

    fn quarantine_row(&self, db: &Connection, operation: Uuid, ordinal: i64, reason: &dyn std::fmt::Display) -> anyhow::Result<()> {
        let changed = db.execute("UPDATE inbox SET state='quarantined' WHERE operation_id=?1 AND ordinal=?2
            AND state IN ('held','dispatching','uncertain','ordinary-pending')", params![operation.to_string(), ordinal])?;
        if changed != 0 {
            eprintln!("maintenance inbox row {ordinal} quarantined in operation {operation}: {reason}");
        }
        Ok(())
    }

    pub(crate) fn quarantine_completion(&self, item: &Item, reason: &dyn std::fmt::Display) -> anyhow::Result<()> {
        self.quarantine_row(&self.inbox()?, item.operation_id, item.ordinal, reason)?;
        self.publish_delivery_counts(item.operation_id)
    }

    pub(super) fn recipient_has_pending(&self, operation: Uuid, recipient: &str) -> anyhow::Result<bool> {
        Ok(self.inbox()?.query_row(
            "SELECT EXISTS (SELECT 1 FROM inbox WHERE operation_id=?1 AND recipient=?2
              AND state IN ('held', 'dispatching', 'uncertain'))",
            params![operation.to_string(), recipient],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn ready_release_head<T>(
        &self,
        op: &Operation,
        now: Timestamp,
        sources: &[Source],
        mut ready: impl FnMut(&Item) -> anyhow::Result<Option<T>>,
    ) -> anyhow::Result<Option<(Item, T)>> {
        for item in self.release_heads(op, now, sources)? {
            match ready(&item) {
                Ok(Some(recipient)) => return Ok(Some((item, recipient))),
                Ok(None) => {}
                Err(error) => eprintln!(
                    "maintenance release recipient {} ({:?}): {error:#}",
                    item.input.recipient, item.input.source
                ),
            }
        }
        Ok(None)
    }

    fn inbox(&self) -> anyhow::Result<Connection> {
        open(&self.root.join(crate::store::domain::MAINTENANCE_INBOX.path))
    }

    pub(crate) fn publication_checkpoint(
        &self,
        claim: &Claim,
        checkpoint: &crate::management::v2::model::EventCheckpoint,
    ) -> anyhow::Result<Option<crate::management::v2::model::EventCheckpoint>> {
        let mut db = self.inbox()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let key = claim.id.to_string();
        let previous: Option<Vec<u8>> = tx
            .query_row(
                "SELECT checkpoint FROM publication_checkpoints WHERE claim_id=?1",
                [&key],
                |row| row.get(0),
            )
            .optional()?;
        if previous.is_none() {
            let added = tx.execute(
                "INSERT INTO publication_checkpoints(claim_id,checkpoint)
                 SELECT ?1,?2 WHERE EXISTS (
                    SELECT 1 FROM inbox WHERE ordinal=?3 AND claim_id=?1
                        AND state IN ('dispatching','ordinary-pending')
                 )",
                params![key, serde_json::to_vec(checkpoint)?, claim.item.ordinal],
            )?;
            ensure!(added == 1, "publication claim changed before send");
        }
        tx.commit()?;
        Ok(previous
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()?)
    }

    pub(crate) fn saved_publication_checkpoint(
        &self,
        claim: &Claim,
    ) -> anyhow::Result<Option<crate::management::v2::model::EventCheckpoint>> {
        let previous: Option<Vec<u8>> = self
            .inbox()?
            .query_row(
                "SELECT checkpoint FROM publication_checkpoints WHERE claim_id=?1",
                [claim.id.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        Ok(previous
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()?)
    }

    pub(crate) fn advance_publication_checkpoint(
        &self,
        claim: &Claim,
        checkpoint: &crate::management::v2::model::EventCheckpoint,
    ) -> anyhow::Result<()> {
        self.inbox()?.execute(
            "UPDATE publication_checkpoints SET checkpoint=?2 WHERE claim_id=?1
              AND EXISTS (SELECT 1 FROM inbox WHERE ordinal=?3 AND claim_id=?1
                          AND state IN ('dispatching', 'uncertain', 'ordinary-pending'))",
            params![claim.id.to_string(), serde_json::to_vec(checkpoint)?, claim.item.ordinal],
        )?;
        Ok(())
    }

    pub(crate) fn claimed_input(
        &self,
        operation: Uuid,
        source: Source,
        recipient: &str,
        generation: u64,
        event_id: &str,
    ) -> anyhow::Result<Option<Input>> {
        let payload: Option<Vec<u8>> = self
            .inbox()?
            .query_row(
                "SELECT payload FROM inbox WHERE operation_id = ?1 AND recipient = ?2
                AND generation = ?3 AND event_id = ?4 AND source = ?5
                AND state = 'dispatching'",
                params![
                    operation.to_string(),
                    recipient,
                    generation.to_string(),
                    event_id,
                    serde_json::to_string(&source)?
                ],
                |row| row.get(0),
            )
            .optional()?;
        Ok(payload.as_deref().map(serde_json::from_slice).transpose()?)
    }

    pub(crate) fn tracks_active_schedule(
        &self,
        event_id: &str,
        recipient: &str,
    ) -> anyhow::Result<bool> {
        let Some(op) = self.read()?.operation.filter(|op| !op.phase.terminal()) else {
            return Ok(false);
        };
        Ok(self.inbox()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM inbox WHERE operation_id=?1 AND source IN (?2,?3)
                AND recipient=?4 AND event_id=?5 AND state IN ('held', 'dispatching', 'uncertain'))",
            params![op.operation_id.to_string(), serde_json::to_string(&Source::Schedule)?,
                serde_json::to_string(&Source::TemplateSchedule)?, recipient, event_id],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn held_owner_page(&self, operation: Uuid, after: i64) -> anyhow::Result<Vec<Item>> {
        let db = self.inbox()?;
        let mut query = db.prepare(
            "SELECT ordinal, payload FROM inbox WHERE operation_id=?1 AND source=?2
                AND state='held' AND claim_id IS NULL AND ordinal>?3 ORDER BY ordinal LIMIT 32",
        )?;
        let rows = query.query_map(
            params![
                operation.to_string(),
                serde_json::to_string(&Source::OwnerInput)?,
                after
            ],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?)),
        )?;
        let rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        let mut items = Vec::new();
        for (ordinal, bytes) in rows {
            if let Some(input) = self.decode_input(&db, operation, ordinal, &bytes)? {
                items.push(Item { ordinal, operation_id: operation, input });
            }
        }
        Ok(items)
    }

    /// These producers keep their own durable retry. A recipient which was
    /// already offline can return to that retry once ordinary admission opens.
    pub(crate) fn return_offline_source(&self, source: Source) -> anyhow::Result<()> {
        ensure!(
            source.has_independent_retry(),
            "source has no independent offline retry"
        );
        self.update(|state| {
            let Some(op) = state
                .operation
                .as_mut()
                .filter(|op| op.phase == Phase::Releasing)
            else {
                return Ok(());
            };
            let mut db = self.inbox()?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let source = serde_json::to_string(&source)?;
            let op_key = op.operation_id.to_string();
            let mut changed = 0;
            for recipient in &op.sessions {
                if recipient.status != SessionStatus::Offline
                    || op.restoration_cohort.contains(&recipient.session_id)
                {
                    continue;
                }
                changed += tx.execute(
                    "UPDATE inbox SET state = 'transferred' WHERE operation_id = ?1
                      AND recipient = ?2 AND source = ?3 AND state = 'held'",
                    params![op_key, recipient.session_id, source],
                )?;
            }
            tx.commit()?;
            if changed != 0 {
                self.update_delivery_counts(op)?;
                state.bump_operation();
            }
            Ok(())
        })
    }

    /// Registers an idempotent source operation without claiming its native
    /// delivery. The state lock orders acceptance against terminal release.
    pub(crate) fn hold_input(&self, input: &Input, now: Timestamp) -> anyhow::Result<Option<Item>> {
        self.update(|state| {
            let Some(op) = state.operation.as_ref().filter(|op| !op.phase.terminal()) else {
                return Ok(None);
            };
            ensure!(
                !input.recipient.is_empty() && !input.event_id.is_empty(),
                "inbox identity is required"
            );
            if let Some(window) = &input.quota_window {
                ensure!(
                    input.source == Source::Quota
                        && !window.account_id.is_empty()
                        && !window.window_id.is_empty(),
                    "inbox quota window identity is required"
                );
            }
            let mut db = self.inbox()?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let source = serde_json::to_string(&input.source)?;
            let prior: Option<(i64, String, Vec<u8>, String)> = tx
                .query_row(
                    "SELECT ordinal, operation_id, payload, state FROM inbox
                 WHERE source = ?1 AND event_id = ?2 AND recipient = ?3
                 ORDER BY ordinal DESC LIMIT 1",
                    params![source, input.event_id, input.recipient],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            let current_operation_id = op.operation_id;
            let admitted = if let Some((ordinal, operation_id, raw, disposition)) = prior {
                let previous: Input = serde_json::from_slice(&raw)?;
                ensure!(
                    previous.payload == input.payload
                        && previous.due_at == input.due_at
                        && previous.quota_window == input.quota_window,
                    "maintenance_request_conflict: event identity already has another payload"
                );
                let operation_id = Uuid::parse_str(&operation_id)?;
                if operation_id == current_operation_id
                    || disposition != "transferred"
                    || !input.source.has_independent_retry()
                {
                    tx.commit()?;
                    self.refresh_delivery_counts(state, operation_id)?;
                    return Ok(Some(Item {
                        ordinal,
                        operation_id,
                        input: previous,
                    }));
                }
                previous
            } else {
                input.clone()
            };
            let payload = serde_json::to_vec(&admitted)?;
            tx.execute(
                "INSERT INTO inbox
                   (operation_id, source, event_id, recipient, admitted_ms, priority, payload)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    current_operation_id.to_string(),
                    source,
                    input.event_id,
                    input.recipient,
                    now.timestamp_millis(),
                    input.source.priority(),
                    payload
                ],
            )?;
            let ordinal = tx.last_insert_rowid();
            tx.commit()?;
            self.refresh_delivery_counts(state, current_operation_id)?;
            Ok(Some(Item {
                ordinal,
                operation_id: current_operation_id,
                input: admitted,
            }))
        })
    }

    pub(crate) fn unsettled_claims(
        &self,
        operation_id: Uuid,
        after: i64,
        limit: usize,
    ) -> anyhow::Result<Vec<Claim>> {
        let db = self.inbox()?;
        let mut query = db.prepare(
            "SELECT ordinal, claim_id, payload, generation FROM inbox
              WHERE operation_id = ?1 AND state IN ('dispatching', 'uncertain') AND ordinal > ?2
              ORDER BY ordinal LIMIT ?3",
        )?;
        let mut claims = Vec::new();
        let rows = query.query_map(params![
            operation_id.to_string(),
            after,
            i64::try_from(limit)?
        ], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, Vec<u8>>(2)?,
            row.get::<_, Option<String>>(3)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
        for (ordinal, id, raw, generation) in rows {
            let Some(input) = self.decode_input(&db, operation_id, ordinal, &raw)? else { continue; };
            let (Some(id), Some(generation)) = (id.and_then(|id| Uuid::parse_str(&id).ok()),
                generation.and_then(|generation| generation.parse().ok())) else {
                self.quarantine_row(&db, operation_id, ordinal, &"invalid dispatch claim")?;
                continue;
            };
            claims.push(Claim {
                id, generation, item: Item { ordinal, operation_id, input },
            });
        }
        Ok(claims)
    }

    /// Rank one head per ready recipient. In-flight or uncertain heads block
    /// only their own recipient. A waiting head ages into a higher priority
    /// lane so that progress does not depend on other traffic becoming idle.
    #[cfg(test)]
    pub(crate) fn next_head(&self, op: &Operation, now: Timestamp) -> anyhow::Result<Option<Item>> {
        Ok(self.release_heads(op, now, &[])?.into_iter().next())
    }

    pub(crate) fn release_heads(
        &self,
        op: &Operation,
        now: Timestamp,
        sources: &[Source],
    ) -> anyhow::Result<Vec<Item>> {
        if op.phase != Phase::Releasing {
            return Ok(Vec::new());
        }
        let db = self.inbox()?;
        let mut query = db.prepare(
            "WITH heads AS (
                SELECT MIN(ordinal) AS ordinal FROM inbox
                 WHERE operation_id = ?1 AND state IN ('held', 'dispatching', 'uncertain')
                 GROUP BY recipient
             )
             SELECT inbox.ordinal, payload FROM inbox JOIN heads USING (ordinal)
              WHERE state = 'held' AND not_before_ms <= ?2
              ORDER BY MAX(0, priority - (MAX(0, ?2 - admitted_ms) / 30000)), ordinal",
        )?;
        let candidates = query.query_map(
            params![op.operation_id.to_string(), now.timestamp_millis()],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?)),
        )?;
        let mut heads = Vec::new();
        for (ordinal, bytes) in candidates.collect::<rusqlite::Result<Vec<_>>>()? {
            let Some(input) = self.decode_input(&db, op.operation_id, ordinal, &bytes)? else { continue; };
            if !sources.is_empty() && !sources.contains(&input.source) {
                continue;
            }
            if input.source.publishes_without_runtime() || op.sessions.iter().any(|session| {
                session.session_id == input.recipient
                    && session.status == SessionStatus::Ready
                    && session.generation.is_some()
            }) {
                heads.push(Item {
                    ordinal,
                    operation_id: op.operation_id,
                    input,
                });
            }
        }
        Ok(heads)
    }

    /// The caller supplies generation from its fresh live recipient check.
    /// A CAS against the current operation and queue head precludes two
    /// dispatch rights. Use source receipts to reconcile across process death.
    pub(crate) fn claim_head(
        &self,
        item: Item,
        generation: u64,
        now: Timestamp,
    ) -> anyhow::Result<Option<Claim>> {
        self.update(|state| {
            let Some(op) = state.operation.as_ref().filter(|op| {
                op.operation_id == item.operation_id && op.phase == Phase::Releasing
            }) else { return Ok(None) };
            if !item.input.source.publishes_without_runtime()
                && !op.sessions.iter().any(|session| session.session_id == item.input.recipient
                && session.status == SessionStatus::Ready && session.generation == Some(generation)) {
                return Ok(None);
            }
            let mut db = self.inbox()?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let op = item.operation_id.to_string();
            let now = now.timestamp_millis();
            let next_dispatch: Option<i64> = tx.query_row(
                "SELECT next_dispatch_ms FROM release_clock WHERE operation_id = ?1",
                [&op], |row| row.get(0),
            ).optional()?;
            if next_dispatch.is_some_and(|next| now < next) {
                return Ok(None);
            }
            let claim = Uuid::new_v4();
            let updated = tx.execute(
                "UPDATE inbox SET state = 'dispatching', generation = ?1, claim_id = ?6,
                                  not_before_ms = ?5
                  WHERE ordinal = ?2 AND operation_id = ?3 AND recipient = ?4
                    AND state = 'held' AND claim_id IS NULL AND not_before_ms <= ?5
                    AND ordinal = (SELECT MIN(ordinal) FROM inbox
                        WHERE operation_id = ?3 AND recipient = ?4
                          AND state IN ('held', 'dispatching', 'uncertain'))",
                params![generation.to_string(), item.ordinal, op, item.input.recipient, now, claim.to_string()],
            )?;
            if updated == 0 {
                return Ok(None);
            }
            tx.execute(
                "INSERT INTO release_clock (operation_id, next_dispatch_ms) VALUES (?1, ?2)
                 ON CONFLICT(operation_id) DO UPDATE SET next_dispatch_ms = excluded.next_dispatch_ms",
                params![op, now + 250],
            )?;
            tx.commit()?;
            Ok(Some(Claim { item, id: claim, generation }))
        })
    }

    pub(crate) fn settle_head(
        &self,
        claim: &Claim,
        settlement: Settlement,
        now: Timestamp,
    ) -> anyhow::Result<()> {
        let (next, pending) = match settlement {
            Settlement::Delivered => ("delivered", false),
            Settlement::ExpiredDuringMaintenance => ("expired", false),
            Settlement::Transferred => ("transferred", false),
            Settlement::ConfirmedNoWrite => ("held", true),
            Settlement::OutcomeUnknown => ("uncertain", false),
        };
        let changed = self.inbox()?.execute(
            "UPDATE inbox SET state = CASE WHEN state = 'ordinary-pending' AND ?1 IN ('held','uncertain')
                                           THEN 'ordinary-pending' ELSE ?1 END,
               not_before_ms = CASE WHEN ?1 = 'uncertain' THEN not_before_ms ELSE ?2 END,
               claim_id = CASE WHEN ?1 = 'uncertain' THEN claim_id ELSE NULL END,
               generation = CASE WHEN ?1 = 'uncertain' THEN generation ELSE NULL END
              WHERE operation_id = ?3 AND ordinal = ?4
                AND claim_id = ?5
                AND state IN ('dispatching', 'uncertain', 'ordinary-pending')",
            params![
                next,
                if pending {
                    now.timestamp_millis() + 1000
                } else {
                    0
                },
                claim.item.operation_id.to_string(),
                claim.item.ordinal,
                claim.id.to_string()
            ],
        )?;
        ensure!(
            changed == 1,
            "maintenance dispatch claim changed before settlement"
        );
        self.publish_delivery_counts(claim.item.operation_id)
    }

    pub(crate) fn handoff_heads(&self, op: &Operation, now: Timestamp, after: i64) -> anyhow::Result<Vec<Handoff>> {
        let db = self.inbox()?;
        let mut query = db.prepare(
            "WITH heads AS (
                SELECT MIN(ordinal) AS ordinal FROM inbox
                 WHERE operation_id = ?1 AND state IN ('held', 'dispatching', 'uncertain')
                 GROUP BY recipient
             )
             SELECT inbox.ordinal, payload, claim_id, state <> 'held' FROM inbox JOIN heads USING (ordinal) WHERE inbox.operation_id = ?1
                AND ordinal > ?5 AND (?2 OR (
                    source NOT IN (?6, ?7) AND ((state = 'held' AND ?3)
                      OR (state IN ('dispatching', 'uncertain') AND MAX(admitted_ms, not_before_ms) <= ?4))))
              ORDER BY ordinal LIMIT 32",
        )?;
        let release_started_at = op.release_started_at.or(op.readiness_deadline).unwrap_or(op.deadline);
        let rows = query.query_map(
            params![
                op.operation_id.to_string(),
                op.daemon_controls_release(),
                now >= release_started_at + TimeDelta::seconds(60),
                (now - TimeDelta::seconds(60)).timestamp_millis(),
                after,
                serde_json::to_string(&Source::FinalReply)?,
                serde_json::to_string(&Source::DelegationWrite)?,
            ],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?, row.get::<_, Option<String>>(2)?, row.get::<_, bool>(3)?)),
        )?;
        let rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        drop(query);
        drop(db);
        // Observe identities first. The exclusive probe drains any earlier
        // dispatch, then ends before revalidation, decoding or repository IO.
        // Later dispatches must win the same row CAS as the transfer.
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let Some(drained) = self.try_dispatch_lock(true)? else {
            return Ok(Vec::new());
        };
        drop(drained);
        if !self.read()?.operation.is_some_and(|current| {
            current.operation_id == op.operation_id && current.phase == Phase::Releasing
                && (!current.owner_forcing_release() || current.has_daemon_release())
                && current.daemon_controls_release() == op.daemon_controls_release()
        }) {
            return Ok(Vec::new());
        }
        let mut heads = Vec::new();
        for (ordinal, bytes, claim_id, was_dispatched) in rows {
            match serde_json::from_slice(&bytes) {
                Ok(input) => heads.push(Handoff { item: Item { ordinal, operation_id: op.operation_id, input }, claim_id, was_dispatched }),
                Err(error) => {
                    let changed = self.inbox()?.execute(
                        "UPDATE inbox SET state='quarantined'
                          WHERE operation_id=?1 AND ordinal=?2 AND claim_id IS ?3
                            AND state IN ('held','dispatching','uncertain')",
                        params![op.operation_id.to_string(), ordinal, claim_id],
                    )?;
                    if changed != 0 {
                        eprintln!("maintenance inbox row {ordinal} quarantined in operation {}: {error}", op.operation_id);
                    }
                }
            }
        }
        Ok(heads)
    }

    /// Owner transfer touches another repository before settlement. Keep its
    /// FIFO head pending and exclude native dispatch even after a crash. The
    /// next handoff scan can recover by the stable client message identity.
    /// The held state and disabled retry also work on predecessor binaries.
    pub(crate) fn reserve_owner_handoff(&self, handoff: &mut Handoff) -> anyhow::Result<bool> {
        let item = &handoff.item;
        ensure!(item.input.source == Source::OwnerInput, "not an owner handoff");
        // A previously dispatched head already blocks other native claims.
        // Keep its exact state, claim, generation and retry time for recovery.
        if handoff.was_dispatched {
            return Ok(false);
        }
        let token = Uuid::new_v4().to_string();
        let changed = self.inbox()?.execute(
            "UPDATE inbox SET claim_id=?4, not_before_ms=?5
              WHERE ordinal=?1 AND operation_id=?2 AND claim_id IS ?3 AND state='held'",
            params![item.ordinal, item.operation_id.to_string(), handoff.claim_id, token, i64::MAX],
        )?;
        if changed != 0 {
            handoff.claim_id = Some(token);
        }
        Ok(changed != 0)
    }

    /// Durable terminal disposition even when the optional input ledger is
    /// disabled. Keep payload, original generation and native claim for audit.
    pub(crate) fn quarantine_unknown_owner(&self, handoff: &Handoff) -> anyhow::Result<bool> {
        let item = &handoff.item;
        ensure!(item.input.source == Source::OwnerInput, "not an owner handoff");
        let changed = self.inbox()?.execute(
            "UPDATE inbox SET state='quarantined'
              WHERE ordinal=?1 AND operation_id=?2 AND claim_id IS ?3
                AND state IN ('held','dispatching','uncertain')",
            params![item.ordinal, item.operation_id.to_string(), handoff.claim_id],
        )?;
        if changed != 0 {
            self.publish_delivery_counts(item.operation_id)?;
        }
        Ok(changed != 0)
    }

    pub(crate) fn complete_handoff(&self, handoff: &Handoff) -> anyhow::Result<bool> {
        let item = &handoff.item;
        let changed = self.inbox()?.execute(
            "UPDATE inbox SET state='transferred', generation=NULL, claim_id=NULL
              WHERE ordinal=?1 AND operation_id=?2 AND claim_id IS ?3
                AND state IN ('held', 'dispatching', 'uncertain')",
            params![item.ordinal, item.operation_id.to_string(), handoff.claim_id],
        )?;
        if changed != 0 {
            self.publish_delivery_counts(item.operation_id)?;
        }
        Ok(changed != 0)
    }

    /// Move ownership to the normal completion publisher without dropping the
    /// original payload or an ambiguous journal write's reconciliation cursor.
    pub(crate) fn forward_completion(&self, handoff: &Handoff) -> anyhow::Result<()> {
        let item = &handoff.item;
        ensure!(item.input.source.publishes_without_runtime(), "not a completion write");
        let db = self.inbox()?;
        let changed = db.execute(
            "UPDATE inbox SET state='ordinary-pending', not_before_ms=0
             WHERE ordinal=?1 AND operation_id=?2 AND claim_id IS ?3
               AND state IN ('held', 'dispatching', 'uncertain')",
            params![item.ordinal, item.operation_id.to_string(), handoff.claim_id],
        )?;
        if changed != 0 {
            self.publish_delivery_counts(item.operation_id)?;
        }
        Ok(())
    }

    pub(crate) fn ordinary_completions(&self, now: Timestamp, after: i64) -> anyhow::Result<Vec<Claim>> {
        let db = self.inbox()?;
        let mut query = db.prepare(
            "SELECT ordinal, operation_id, payload, claim_id FROM inbox WHERE state='ordinary-pending'
             AND not_before_ms<=?1 AND ordinal>?2 ORDER BY ordinal LIMIT 16",
        )?;
        let rows = query.query_map(params![now.timestamp_millis(), after], |row| Ok((
            row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, Vec<u8>>(2)?, row.get::<_, Option<String>>(3)?,
        )))?.collect::<rusqlite::Result<Vec<_>>>()?;
        let mut claims = Vec::new();
        for (ordinal, operation, bytes, existing) in rows {
            let operation_id = Uuid::parse_str(&operation)?;
            let Some(input) = self.decode_input(&db, operation_id, ordinal, &bytes)? else { continue };
            let id = match existing {
                Some(value) => Uuid::parse_str(&value)?,
                None => {
                    let id = Uuid::new_v4();
                    if db.execute("UPDATE inbox SET claim_id=?1, generation='0'
                        WHERE ordinal=?2 AND state='ordinary-pending' AND claim_id IS NULL",
                        params![id.to_string(), ordinal])? == 0 { continue; }
                    id
                }
            };
            claims.push(Claim { item: Item { ordinal, operation_id, input }, id, generation: 0 });
        }
        Ok(claims)
    }

    pub(crate) fn defer_ordinary_completion(&self, claim: &Claim, now: Timestamp) -> anyhow::Result<()> {
        let changed = self.inbox()?.execute(
            "UPDATE inbox SET ordinary_attempts=MIN(ordinary_attempts+1, 6),
                not_before_ms=?1 + MIN(60000, 1000 * (1 << MIN(ordinary_attempts+1, 6)))
              WHERE ordinal=?2 AND operation_id=?3 AND claim_id=?4 AND state='ordinary-pending'",
            params![now.timestamp_millis(), claim.item.ordinal, claim.item.operation_id.to_string(), claim.id.to_string()],
        )?;
        if changed != 0 {
            self.publish_delivery_counts(claim.item.operation_id)?;
        }
        Ok(())
    }

    pub(crate) fn transferred_owner_recipients(&self, operation: Uuid, after: i64) -> anyhow::Result<Vec<(i64, String)>> {
        let db = self.inbox()?;
        let mut query = db.prepare("SELECT MIN(ordinal), recipient FROM inbox
            WHERE operation_id=?1 AND source=?2 AND state='transferred' AND ordinal>?3
            GROUP BY recipient ORDER BY MIN(ordinal) LIMIT 32")?;
        let rows = query.query_map(params![operation.to_string(), serde_json::to_string(&Source::OwnerInput)?, after],
            |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn requeue_if_generation_changed(
        &self,
        claim: &Claim,
        current_generation: u64,
        source_confirms_unsubmitted: impl FnOnce() -> anyhow::Result<bool>,
    ) -> anyhow::Result<bool> {
        if claim.generation == current_generation {
            return Ok(false);
        }
        let Some(_drained) = self.try_dispatch_lock(true)? else {
            return Ok(false);
        };
        let dispatching: bool = self.inbox()?.query_row(
            "SELECT EXISTS (SELECT 1 FROM inbox WHERE ordinal=?1 AND claim_id=?2 AND state='dispatching')",
            params![claim.item.ordinal, claim.id.to_string()], |row| row.get(0),
        )?;
        if !dispatching {
            return Ok(false);
        }
        if !source_confirms_unsubmitted()? {
            return Ok(false);
        }
        self.settle_head(claim, Settlement::ConfirmedNoWrite, Utc::now())?;
        Ok(true)
    }

    pub(crate) fn update_delivery_counts(&self, op: &mut Operation) -> anyhow::Result<()> {
        for session in &mut op.sessions {
            session.delivery = super::Delivery::default();
        }
        let db = self.inbox()?;
        let mut query = db.prepare(
            "SELECT recipient, state, COUNT(*), SUM(ordinary_attempts >= 2) FROM inbox
            WHERE operation_id = ?1 GROUP BY recipient, state",
        )?;
        for row in query.query_map([op.operation_id.to_string()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })? {
            let (recipient, state, count, failing) = row?;
            let count = u64::try_from(count)?;
            let index = op
                .sessions
                .iter()
                .position(|session| session.session_id == recipient)
                .unwrap_or_else(|| {
                    op.sessions.push(super::Session {
                        session_id: recipient.clone(),
                        name: recipient,
                        runtime: "unknown".into(),
                        generation: None,
                        turn_id: None,
                        status: SessionStatus::Unavailable,
                        blocking_reason: Some("recipient_missing_from_inventory".into()),
                        blocked_since: None,
                        next_deadline: None,
                        last_evidence_at: None,
                        delivery: super::Delivery::default(),
                    });
                    op.sessions.len() - 1
                });
            let session = &mut op.sessions[index];
            match state.as_str() {
                "delivered" => session.delivery.released += count,
                "expired" => session.delivery.expired += count,
                "transferred" => session.delivery.transferred += count,
                "ordinary-pending" => {
                    session.delivery.ordinary_pending += count;
                    session.delivery.publication_failed += u64::try_from(failing)?;
                }
                "quarantined" => session.delivery.quarantined += count,
                _ => session.delivery.pending += count,
            }
        }
        Ok(())
    }
}

pub(crate) fn hold(input: &Input) -> anyhow::Result<Option<Item>> {
    match Store::configured()? {
        Some(store) => store.hold_input(input, Utc::now()),
        None => Ok(None),
    }
}

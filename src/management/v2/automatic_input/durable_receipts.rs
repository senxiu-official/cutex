//! Receipts an earlier Claude runtime generation left in the adapter's
//! durable store (r360 ordered result receipts across a restart).
//!
//! A replaced generation may have persisted an input in model context, with
//! its receipt, and stopped before Management confirmed it. The replacement
//! must not ask its own runtime to attest to the old generation's key; this
//! reads the old receipt from the same thread's adapter database instead,
//! read-only. A receipt counts only when the adapter itself would still
//! report it (its inbox row exists and is neither reverted nor inherited, and
//! a busy input's context turn is not reverted), its receipt turn is in the
//! same thread and not reverted, its stored envelope is the caller's (same
//! owner, thread, original generation and message), and it validates against
//! the original binding exactly as a status reply would. Nothing here writes
//! adapter state, synthesizes a receipt or resubmits an input. Missing or
//! mismatching evidence leaves the input awaiting confirmation.

use crate::app_server::external_input::{Envelope, Receipt};
use rusqlite::{OpenFlags, OptionalExtension};
use std::path::PathBuf;

/// The longest a read may wait for the adapter's lock. A batch reads in one
/// transaction, so this bounds the whole batch (callers may hold an input lane).
const BUSY_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

/// The receipt of one message, as the adapter's `_status` would report it.
/// `?1` thread, `?2` message. Each SELECT line stays keyed for the store ratchet.
const RECEIPT: &str = "SELECT e.envelope, e.receipt FROM external_inputs e WHERE e.thread_id=?1 AND e.message_id=?2 AND e.receipt IS NOT NULL
     AND EXISTS(SELECT 1 FROM turns t WHERE t.id=json_extract(e.receipt,'$.turnId') AND t.thread_id=e.thread_id AND t.reverted=0)
     AND CASE WHEN EXISTS(SELECT 1 FROM inputs i WHERE i.thread_id=e.thread_id AND i.message_id=e.message_id)
       THEN EXISTS(SELECT 1 FROM inputs i WHERE i.thread_id=e.thread_id AND i.message_id=e.message_id AND i.state NOT IN ('reverted','inherited') {busy})
       ELSE EXISTS(SELECT 1 FROM notes n WHERE n.thread_id=e.thread_id AND n.message_id=e.message_id AND n.state NOT IN ('reverted','inherited')) END";
/// A busy input read by a later turn counts as reverted with that turn.
const BUSY_CONTEXT: &str = "AND NOT EXISTS(SELECT 1 FROM busy_inputs b JOIN turns c ON c.id=b.context_turn_id WHERE b.thread_id=i.thread_id AND b.message_id=i.message_id AND c.reverted<>0)";
const HAS_BUSY_INPUTS: &str = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='busy_inputs'";

/// The current Claude binding of a session: its thread and generation, and
/// the adapter database that keeps every generation's receipts of that thread.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ClaudeAdapter {
    pub(crate) thread: String,
    pub(crate) generation: u64,
    database: PathBuf,
}

impl ClaudeAdapter {
    pub(crate) fn current(session: &str) -> anyhow::Result<Option<Self>> {
        let Some(record) = crate::session::store::session_row_by_key(session)? else { return Ok(None) };
        if record.cutex_session_id != session {
            return Ok(None);
        }
        Ok(record.claude_session.as_ref().map(|claude| Self {
            thread: claude.thread_id.clone(),
            generation: record.runtime_generation,
            database: claude.state_dir.join("state.sqlite3"),
        }))
    }

    /// The binding did not change while its evidence was read.
    pub(crate) fn unchanged(&self, session: &str) -> anyhow::Result<bool> {
        Ok(Self::current(session)?.as_ref() == Some(self))
    }

    /// The stored envelope (as JSON) and receipt of each of `messages` from an
    /// older `generation` of this thread, in order; `None` where the adapter
    /// would not report a receipt. One read-only connection and one read
    /// transaction serve the whole batch: at most one lock wait, and every
    /// member is read from the same snapshot. The caller decides whether each
    /// envelope is the one it sent and validates its receipt.
    pub(crate) fn old_receipts(
        &self,
        generation: u64,
        messages: &[&str],
    ) -> anyhow::Result<Vec<Option<(serde_json::Value, Receipt)>>> {
        if generation >= self.generation || messages.is_empty() || !self.database.try_exists()? {
            return Ok(vec![None; messages.len()]);
        }
        let db = rusqlite::Connection::open_with_flags(
            &self.database,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        db.busy_timeout(BUSY_WAIT)?;
        let read = db.unchecked_transaction()?;
        let busy = read.query_row(HAS_BUSY_INPUTS, [], |_| Ok(())).optional()?.is_some();
        let mut query = read.prepare(&RECEIPT.replace("{busy}", if busy { BUSY_CONTEXT } else { "" }))?;
        let mut found = Vec::with_capacity(messages.len());
        for message in messages {
            let row: Option<(String, String)> = query
                .query_row([self.thread.as_str(), message], |row| Ok((row.get(0)?, row.get(1)?)))
                .optional()?;
            // A malformed row is no evidence for that member alone.
            found.push(row.and_then(|(envelope, receipt)| self.stored(generation, message, &envelope, &receipt)));
        }
        Ok(found)
    }

    /// One message's [`Self::old_receipts`].
    pub(crate) fn old_receipt(&self, generation: u64, message: &str) -> anyhow::Result<Option<(serde_json::Value, Receipt)>> {
        Ok(self.old_receipts(generation, &[message])?.pop().flatten())
    }

    fn stored(&self, generation: u64, message: &str, envelope: &str, receipt: &str) -> Option<(serde_json::Value, Receipt)> {
        let envelope: serde_json::Value = serde_json::from_str(envelope).ok()?;
        if envelope["ownerId"].as_str().is_none()
            || envelope["threadId"].as_str() != Some(self.thread.as_str())
            || envelope["runtimeGeneration"].as_u64() != Some(generation)
            || envelope["message"]["id"].as_str() != Some(message)
        {
            return None;
        }
        Some((envelope, serde_json::from_str(receipt).ok()?))
    }
}

/// `stored` is `expected` (every field cutex sent; an adapter may add fields).
pub(crate) fn same_envelope(stored: &serde_json::Value, expected: &Envelope) -> bool {
    serde_json::to_value(expected).ok().as_ref().and_then(serde_json::Value::as_object)
        .is_some_and(|fields| fields.iter().all(|(key, value)| stored.get(key) == Some(value)))
}

/// The receipt validates for `envelope` against its original binding.
pub(crate) fn valid_for(receipt: &Receipt, envelope: &Envelope) -> bool {
    envelope.validate().is_ok() && receipt.validate(&binding(envelope.owner_id.clone(), envelope.thread_id.clone(), envelope.runtime_generation), &envelope.key()).is_ok()
}

fn binding(owner_id: String, thread_id: String, runtime_generation: u64) -> crate::launch::stock::ExternalInputBinding {
    crate::launch::stock::ExternalInputBinding { version: 1, owner_id, thread_id, runtime_generation, canonical_byte_limit: Default::default() }
}

/// A delegation result retired with its replaced generation
/// (`runtimeGenerationChanged`). Its publication is gone; the frozen event
/// still names the message, text, view and source it was sent with, so the
/// envelope cutex sent is rebuilt exactly as the batch built it. Returns the
/// receipt turn when the old generation persisted exactly that envelope.
pub(crate) fn retired_result_turn(
    event: &crate::asks::model::EventOutboxRecord,
    submission: &crate::asks::scheduler::Submission,
    current_generation: u64,
) -> anyhow::Result<Option<String>> {
    let session = &event.cutex_session_id;
    let Some(generation) = event.held_runtime_generation else { return Ok(None) };
    // Owner images are never part of a result; rebuilding them would pin keys.
    if submission.message_id != event.native_message_id
        || submission.view.as_ref().and_then(|view| view.pointer("/data/ownerImageRefs")).is_some()
    {
        return Ok(None);
    }
    let Some(adapter) = ClaudeAdapter::current(session)? else { return Ok(None) };
    if adapter.generation != current_generation || generation >= current_generation {
        return Ok(None);
    }
    let Some((stored, receipt)) = adapter.old_receipt(generation, &event.native_message_id)? else {
        return Ok(None);
    };
    // Automatic batches send results with structured views (claude_ordered_input).
    let Ok(expected) = submission.envelope(&binding(session.clone(), adapter.thread.clone(), generation), true) else {
        return Ok(None);
    };
    let matches = same_envelope(&stored, &expected) && valid_for(&receipt, &expected);
    // Evidence read for a binding that changed meanwhile proves nothing.
    Ok((matches && adapter.unchanged(session)?).then_some(receipt.turn_id))
}

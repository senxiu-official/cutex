//! r274.2 §9.6: the input ledger follows a confirmed history revert.
//!
//! `cutex/session/history/revert` removes turns from the native thread. Every
//! ledger record of that session bound to one of the confirmed
//! `removedTurnIds` (`turnId` exactly equal) that is `inContext`,
//! `accepted`, `uncertain`, `sending` or an owner `failed` becomes
//! `discarded{historyReverted}` (surface `none`), through the normal batch
//! write (one `stateRevision`, one `cutex/input/stateChanged` per record).
//! Evidence, `turnId` and `timelineItemId` stay as audit;
//! `details.historyRevert = {actionId, turnId}`. Nothing else is touched:
//! kept turns, records without a turn (waiting / nextUp / pendingNotes),
//! other sessions. Never guessed from text, time or page gaps.
//!
//! Crash recovery: the settle engine retries transient I/O failures at startup
//! reads the persisted revert receipts and applies the same idempotent
//! retraction:
//! - Codex / isolated: `runtime/history-reverts/<action>/receipt.json`
//!   (`status: "complete"`, `threadId` → the one Codex session bound to it);
//! - Claude: `<state_dir>/session-operations/<action>.json`
//!   (`runtime/claude/sessions/<sid>/…`; `state: "completed"`,
//!   `historyCommitted: true`).
//!
//! - DSH / Kimi: the same `runtime/history-reverts` directory, with
//!   `status: "completed"` and matching Cutex, facade and native session ids.
//!   The receipt's ledger fence protects later executions of reused turn ids.

use crate::platform::lock_accounting::checked_operation;
use std::path::{Path, PathBuf};
use std::time::Instant;
use super::input_ledger_settle::RecoveryBackoff;

use serde_json::{json, Value};

use super::input_ledger::{
    self as il, Expect, InputKind, InputLedger, InputRecord, InputState, LedgerError, Next, Transition,
    HISTORY_REVERTED, MAX_BATCH_ITEMS,
};

/// Log name.
pub const LOG: &str = "cutex-input-ledger-history-revert";
/// `details` key of a retracted record.
pub const DETAILS_KEY: &str = "historyRevert";

/// Whether `record` is retracted by a revert that removed `removed`.
pub fn candidate(record: &InputRecord, removed: &[String]) -> bool {
    let bound = record.turn_id.as_deref().is_some_and(|turn| removed.iter().any(|gone| gone == turn));
    bound
        && match record.state {
            InputState::InContext | InputState::Accepted | InputState::Uncertain | InputState::Sending => true,
            InputState::Failed => record.kind == InputKind::Owner,
            _ => false,
        }
}

/// The `discarded{historyReverted}` write of `record`: its details plus
/// `historyRevert = {actionId, turnId}`.
pub fn retraction(record: &InputRecord, action_id: Option<&str>) -> Next {
    let mut details = if record.details.is_object() { record.details.clone() } else { json!({}) };
    details[DETAILS_KEY] = json!({"actionId": action_id, "turnId": record.turn_id});
    Next::discarded(HISTORY_REVERTED).details(details)
}

/// Retract `session`'s records bound to `removed` (idempotent: a retracted
/// record is terminal and no candidate). Publishes each changed record.
/// A record that moves meanwhile (rev conflict) is read again, at most
/// three times. Returns the changed transitions.
#[cfg(test)]
fn retract(
    ledger: &InputLedger,
    session: &str,
    removed: &[String],
    action_id: Option<&str>,
) -> Result<Vec<Transition>, LedgerError> {
    retract_matching(ledger, session, removed, action_id, |_| true)
}

fn retract_matching(
    ledger: &InputLedger,
    session: &str,
    removed: &[String],
    action_id: Option<&str>,
    matches_execution: impl Fn(&InputRecord) -> bool,
) -> Result<Vec<Transition>, LedgerError> {
    let mut out = Vec::new();
    if removed.is_empty() {
        return Ok(out);
    }
    let mut last_conflict = None;
    for _ in 0..3 {
        let records: Vec<InputRecord> =
            ledger.turn_records(session, removed)?.into_iter()
                .filter(|record| candidate(record, removed) && matches_execution(record)).collect();
        if records.is_empty() {
            return Ok(out);
        }
        last_conflict = None;
        for chunk in records.chunks(MAX_BATCH_ITEMS) {
            let items = chunk
                .iter()
                .map(|record| (record.input_id.clone(), Expect::rev(record.rev), retraction(record, action_id)))
                .collect();
            match ledger.transition_batch(session, items) {
                Ok(transitions) => {
                    for transition in transitions.into_iter().filter(|transition| transition.changed) {
                        if let Err(error) = il::publish(&transition) {
                            eprintln!("{LOG}: publish {session}/{}: {error:#}", transition.record.input_id);
                        }
                        out.push(transition);
                    }
                }
                Err(error @ LedgerError::Conflict { .. }) => last_conflict = Some(error),
                Err(error) => return Err(error),
            }
        }
        if last_conflict.is_none() {
            return Ok(out);
        }
    }
    match last_conflict {
        Some(error) => Err(error),
        None => Ok(out),
    }
}

/// `history_revert::dispatch` after the native commit: retract on the
/// process ledger (switch on only). A failure is logged, never returned:
/// the revert is committed, and the startup recovery repairs the ledger.
pub fn after_revert(session: &str, removed: &[String], action_id: Option<&str>, runtime: &Value) {
    if removed.is_empty() || !il::enabled() {
        return;
    }
    let ledger = match il::default_ledger() {
        Ok(ledger) => ledger,
        Err(error) => {
            eprintln!("{LOG}: {session}: ledger unavailable: {error:#}");
            return;
        }
    };
    let acp_fence = if runtime["method"] == "dsh/thread/revert" {
        let Some(fence) = read_acp_fence(&runtime["result"]) else {
            eprintln!("{LOG}: {session}: ACP revert did not record a usable ledger fence");
            return;
        };
        Some(fence)
    } else {
        None
    };
    match retract_matching(ledger, session, removed, action_id,
        |record| acp_fence.as_ref().is_none_or(|fence| fence.matches(record))) {
        Ok(transitions) => {
            if !transitions.is_empty() {
                super::input_ledger_settle::mark_dirty(session);
            }
        }
        Err(error) => eprintln!("{LOG}: {session}: retraction after revert {}: {error}", action_id.unwrap_or("?")),
    }
}

// ---------------------------------------------------------------------------
// Startup recovery from persisted receipts

/// A completed, committed revert read from its receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Receipt {
    pub session: String,
    pub action_id: Option<String>,
    pub removed: Vec<String>,
    pub acp_fence: Option<AcpLedgerFence>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcpLedgerFence {
    /// Durable snapshot taken while the runtime was stopped before the swap.
    Records(std::collections::BTreeMap<String, u64>),
    /// Legacy receipt: only rows last changed before the old log was swapped.
    LegacyStartedAt(chrono::DateTime<chrono::FixedOffset>),
}

impl AcpLedgerFence {
    fn matches(&self, record: &InputRecord) -> bool {
        match self {
            Self::Records(records) => records.get(&record.input_id) == Some(&record.rev),
            Self::LegacyStartedAt(cutoff) => chrono::DateTime::parse_from_rfc3339(&record.updated_at)
                .is_ok_and(|updated| updated < *cutoff),
        }
    }
}

/// What the recovery needs of a session record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionView {
    pub id: String,
    pub thread_id: Option<String>,
    /// Claude: the adapter's state directory (`session-operations/` in it).
    pub claude_state_dir: Option<PathBuf>,
    /// A Codex session (neither Claude nor DSH).
    pub codex: bool,
    pub acp_native_session_id: Option<String>,
}

impl SessionView {
    pub fn of(record: &crate::session::model::CutexSessionRecord) -> Self {
        Self {
            id: record.cutex_session_id.clone(),
            thread_id: record.app_server_thread_id().map(str::to_string),
            claude_state_dir: record.claude_session.as_ref().map(|session| session.state_dir.clone()),
            codex: record.claude_session.is_none() && record.dsh_session.is_none(),
            acp_native_session_id: record.dsh_session.as_ref()
                .filter(|session| session.flavor != crate::runtime::dsh::AcpFlavor::Antigravity)
                .and_then(|session| session.native_session_id.clone()),
        }
    }
}

fn removed_turns(receipt: &Value) -> Option<Vec<String>> {
    let turns: Vec<String> = receipt
        .get("removedTurnIds")?
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .filter(|turn| !turn.is_empty())
        .map(str::to_string)
        .collect();
    (!turns.is_empty()).then_some(turns)
}

/// A Codex `receipt.json` (cli_app `session_history`): `status: "complete"`
/// (written only after the retained history was read back), its `threadId`
/// bound to exactly one Codex session.
pub fn codex_receipt(receipt: &Value, sessions: &[SessionView]) -> Option<Receipt> {
    if receipt.get("status").and_then(Value::as_str) != Some("complete") {
        return None;
    }
    let removed = removed_turns(receipt)?;
    let thread = receipt.get("threadId").and_then(Value::as_str).filter(|thread| !thread.is_empty())?;
    let mut bound = sessions.iter().filter(|session| session.codex && session.thread_id.as_deref() == Some(thread));
    let session = bound.next()?;
    if bound.next().is_some() {
        return None;
    }
    Some(Receipt {
        session: session.id.clone(),
        action_id: receipt.get("actionId").and_then(Value::as_str).map(str::to_string),
        removed,
        acp_fence: None,
    })
}

/// A Claude adapter receipt (`session_ops.py` `audit`): `state:
/// "completed"`, `historyCommitted: true`, of this session's thread.
pub fn claude_receipt(receipt: &Value, session: &SessionView) -> Option<Receipt> {
    if receipt.get("state").and_then(Value::as_str) != Some("completed")
        || receipt.get("historyCommitted") != Some(&Value::Bool(true))
    {
        return None;
    }
    let removed = removed_turns(receipt)?;
    if let (Some(thread), Some(own)) = (receipt.get("threadId").and_then(Value::as_str), session.thread_id.as_deref()) {
        if thread != own {
            return None;
        }
    }
    Some(Receipt {
        session: session.id.clone(),
        action_id: receipt.get("actionId").and_then(Value::as_str).map(str::to_string),
        removed,
        acp_fence: None,
    })
}

fn acp_receipt(receipt: &Value, sessions: &[SessionView]) -> Option<Receipt> {
    if receipt["status"].as_str()? != "completed" {
        return None;
    }
    let session_id = receipt["cutexSessionId"].as_str()?;
    let thread_id = receipt["threadId"].as_str()?;
    let native_id = receipt["nativeSessionId"].as_str()?;
    let session = sessions.iter().find(|session| {
        session.id == session_id
            && session.thread_id.as_deref() == Some(thread_id)
            && session.acp_native_session_id.as_deref() == Some(native_id)
    })?;
    Some(Receipt {
        session: session.id.clone(),
        action_id: Some(receipt["actionId"].as_str()?.to_string()),
        removed: removed_turns(receipt)?,
        acp_fence: Some(read_acp_fence(receipt)?),
    })
}

fn read_acp_fence(receipt: &Value) -> Option<AcpLedgerFence> {
    match receipt.get("inputLedgerTargets") {
        Some(value) => Some(AcpLedgerFence::Records(serde_json::from_value(value.clone()).ok()?)),
        None => Some(AcpLedgerFence::LegacyStartedAt(
            chrono::DateTime::parse_from_rfc3339(receipt["startedAt"].as_str()?).ok()?,
        )),
    }
}

fn read_json(path: &Path) -> std::io::Result<Option<Value>> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes).ok()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn receipt_entries(path: &Path) -> std::io::Result<Vec<std::fs::DirEntry>> {
    match checked_operation!(DirectoryScan, std::fs::read_dir(path)) {
        Ok(entries) => entries.collect(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(error),
    }
}

/// Every completed, committed revert receipt on this host: Codex ones under
/// `runtime_dir/history-reverts/`, Claude ones under each Claude session's
/// state directory. An I/O failure leaves the scan incomplete.
pub fn receipts(runtime_dir: &Path, sessions: &[SessionView]) -> std::io::Result<Vec<Receipt>> {
    let mut out = Vec::new();
    let mut dirs = receipt_entries(&runtime_dir.join("history-reverts"))?;
    dirs.sort_by_key(std::fs::DirEntry::file_name);
    for dir in dirs {
        if !dir.file_type()?.is_dir() { continue; }
        if let Some(receipt) = read_json(&dir.path().join("receipt.json"))?
            .and_then(|value| codex_receipt(&value, sessions).or_else(|| acp_receipt(&value, sessions))) {
            out.push(receipt);
        }
    }
    for session in sessions {
        let Some(state_dir) = &session.claude_state_dir else { continue };
        let mut files: Vec<PathBuf> = receipt_entries(&state_dir.join("session-operations"))?
            .into_iter()
            .map(|entry| entry.path())
            .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("json"))
            .collect();
        files.sort();
        for file in files {
            if let Some(receipt) = read_json(&file)?.and_then(|value| claude_receipt(&value, session)) {
                out.push(receipt);
            }
        }
    }
    Ok(out)
}

/// Apply every receipt's retraction; `(receipts, retracted records)`.
pub fn recover(ledger: &InputLedger, receipts: &[Receipt]) -> anyhow::Result<(usize, usize)> {
    let mut retracted = 0;
    for receipt in receipts {
        let transitions = retract_matching(ledger, &receipt.session, &receipt.removed, receipt.action_id.as_deref(),
            |record| receipt.acp_fence.as_ref().is_none_or(|fence| fence.matches(record)))?;
        if !transitions.is_empty() {
            retracted += transitions.len();
            super::input_ledger_settle::mark_dirty(&receipt.session);
        }
    }
    Ok((receipts.len(), retracted))
}

/// Once per settle engine start, with backoff until the scan completes.
#[derive(Debug, Default)]
pub struct Recovery {
    done: bool,
    retry: RecoveryBackoff,
}

impl Recovery {
    pub fn start() -> Self {
        Self::default()
    }

    pub fn done(&self) -> bool {
        self.done
    }

    pub fn step(&mut self, ledger: &InputLedger) {
        self.step_with(Instant::now(), || {
            let runtime_dir = crate::config::paths::runtime_dir()?;
            let sessions: Vec<SessionView> = crate::session::store::load_cutex_session_store_shared()?
                .sessions.values().map(SessionView::of).collect();
            recover(ledger, &receipts(&runtime_dir, &sessions)?)
        });
    }

    fn step_with(&mut self, now: Instant, scan: impl FnOnce() -> anyhow::Result<(usize, usize)>) {
        if self.done || !self.retry.ready(now) { return; }
        match scan() {
            Ok((count, retracted)) => {
                self.done = true;
                if retracted > 0 {
                    eprintln!("{LOG}: retracted {retracted} record(s) from {count} committed revert receipt(s)");
                }
            }
            Err(error) => {
                eprintln!("{LOG}: recovery incomplete: {error:#}");
                self.retry.failed(now);
            }
        }
    }
}

#[cfg(test)]
#[path = "input_ledger_revert_tests.rs"]
mod tests;

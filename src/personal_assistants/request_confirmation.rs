//! Narrow authority for one request confirmation from one fresh Owner reply.
use super::{
    fault, owner_instruction::OwnerInstruction, project_admin::VerifiedCaller, require,
    self_actions::RecordedSource, DirectorRequest,
};
use anyhow::Result;
use rusqlite::{params, OptionalExtension, Transaction};

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_request_confirmation_windows (
    request_id TEXT PRIMARY KEY REFERENCES pa_requests(id) ON DELETE CASCADE, request_revision INTEGER NOT NULL,
    after_source_seq INTEGER NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pa_request_owner_confirmations (
    session TEXT NOT NULL, input_id TEXT NOT NULL,
    request_id TEXT NOT NULL, request_revision INTEGER NOT NULL,
    action_id TEXT NOT NULL, source_seq INTEGER NOT NULL, turn_id TEXT NOT NULL,
    PRIMARY KEY(session,input_id)
) WITHOUT ROWID;";

/// Updating a request body/state creates a new monotonic reply window. Ingress
/// and requests share this database, so equal timestamps and clock changes do
/// not turn an older input into a confirmation of a later request revision.
pub(super) fn record_revision(tx: &Transaction<'_>, request: &DirectorRequest) -> Result<()> {
    let revision = i64::try_from(request.revision)?;
    tx.execute_batch(SCHEMA)?;
    tx.execute("INSERT INTO pa_request_confirmation_windows(request_id,request_revision,after_source_seq)
        VALUES(?1,?2,(SELECT coalesce(max(seq),0) FROM pa_owner_sources))
        ON CONFLICT(request_id) DO UPDATE SET request_revision=excluded.request_revision,after_source_seq=excluded.after_source_seq
        WHERE request_revision<>excluded.request_revision", params![request.id,revision])?;
    Ok(())
}

pub(super) fn admit(
    tx: &Transaction<'_>,
    caller: &VerifiedCaller,
    source: &OwnerInstruction,
    request: &str,
    revision: u64,
    action: &str,
    explicit_turn: Option<&str>,
) -> Result<()> {
    let revision = i64::try_from(revision)?;
    let turn = explicit_turn.ok_or_else(|| fault("owner_source_turn_required"))?;
    require(
        source.turn_id() == Some(turn) && caller.confirming_turn() == Some(turn),
        "owner_source_turn_changed",
    )?;
    tx.execute_batch(SCHEMA)?;
    let reused: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM pa_request_owner_confirmations WHERE session=?1 AND input_id=?2)",
        params![caller.session_id().as_str(),source.input_id()], |r|r.get(0))?;
    require(!reused, "owner_source_reused")?;
    let watermark: Option<(i64,i64)> = tx.query_row("SELECT request_revision,after_source_seq FROM pa_request_confirmation_windows WHERE request_id=?1",
        [request], |r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    require(
        watermark
            .is_some_and(|(expected, after)| expected == revision && source.source_seq() > after),
        "owner_source_stale",
    )?;
    tx.execute("INSERT INTO pa_request_owner_confirmations(session,input_id,request_id,request_revision,action_id,source_seq,turn_id)
        VALUES(?1,?2,?3,?4,?5,?6,?7)", params![caller.session_id().as_str(),source.input_id(),request,revision,action,source.source_seq(),turn])?;
    Ok(())
}

/// Recovery checks the admission's durable binding, not a new or guessed turn.
pub(super) fn require_admitted(
    tx: &Transaction<'_>,
    source: &RecordedSource,
    request: &str,
    revision: u64,
) -> Result<()> {
    let revision = i64::try_from(revision)?;
    tx.execute_batch(SCHEMA)?;
    let bound: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pa_request_owner_confirmations
        WHERE session=?1 AND input_id=?2 AND request_id=?3 AND request_revision=?4 AND turn_id=?5)",
        params![
            source.session_id(),
            source.input_id(),
            request,
            revision,
            source.turn_id()
        ],
        |r| r.get(0),
    )?;
    require(bound, "owner_source_unverified")
}

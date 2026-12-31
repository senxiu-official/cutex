//! Project tree reads share the existing AskStore WAL snapshot. The additive
//! expression indexes are maintained by SQLite, including for older writers.
use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, params};

use super::lineage::{DelegationRef, MAX_LINEAGE_NODES, ParentFact, reference_key};
use super::store::{AskState, ask_state_from_owned_rows};
use crate::management::v2::hot_store::{self, Rows};

const HOT_INDEX: &str = "asks_tree_hot_project";
const COLD_INDEX: &str = "asks_tree_cold_project";
const PROJECT: &str = "json_extract(CAST(value_json AS TEXT),'$.projectId')";
const HOT: &str = "store='asks' AND collection='asks'";
const COLD: &str = "collection='asks'";

fn object_exists(db: &Connection, kind: &str, name: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type=?1 AND name=?2)",
        [kind, name],
        |row| row.get(0),
    )
}

/// Runs on the background worker only. A busy writer defers this opportunistic
/// backfill. Each index is complete when it first becomes visible to readers.
pub(super) fn prepare(database: &Path) -> anyhow::Result<bool> {
    if hot_store::generation(database, "asks")?.is_none() {
        return Ok(false);
    }
    let db = super::archive::open(database)?;
    db.busy_timeout(Duration::ZERO)?;
    #[cfg(test)]
    super::overview_headers::cost_tests::trace_indexes(&db);
    if !object_exists(&db, "index", HOT_INDEX)? {
        db.execute_batch(&format!(
            "CREATE INDEX IF NOT EXISTS {HOT_INDEX} ON hot_store_rows({PROJECT},row_key) WHERE {HOT};"
        ))?;
    }
    super::collection_window::prepare(&db, false)?;
    if !object_exists(&db, "table", "asks_archive_rows")? {
        return Ok(false);
    }
    if !object_exists(&db, "index", COLD_INDEX)? {
        db.execute_batch(&format!(
            "CREATE INDEX IF NOT EXISTS {COLD_INDEX} ON asks_archive_rows({PROJECT},row_key) WHERE {COLD};"
        ))?;
    }
    super::collection_window::prepare(&db, true)?;
    Ok(true)
}

/// Read the project's rows, the tree's singleton metadata, and only the
/// directly referenced cross-project asks and per-node status keys. No
/// unrelated answers, artifacts, deliveries, events, or receipts are decoded.
pub(super) fn load(
    database: &Path,
    project: &str,
    host: &str,
    root: Option<&str>,
) -> anyhow::Result<Option<AskState>> {
    hot_store::verified_snapshot(database, "asks", |db, _| {
        let cold = super::archive::persisted_cutoff_in(db)?.is_some();
        // During installation the same narrow read works without index hints.
        let hot_hint = if object_exists(db,"index",HOT_INDEX)? {format!("INDEXED BY {HOT_INDEX}")} else {String::new()};
        let cold_hint = if cold && object_exists(db,"index",COLD_INDEX)? {format!("INDEXED BY {COLD_INDEX}")} else {String::new()};
        // Root-scoped queries apply descendant intersection in the existing
        // projection. Do not truncate its input before that intersection.
        let limit = if root.is_some() { i64::MAX } else { MAX_LINEAGE_NODES as i64 + 1 };
        let mut rows = Rows::new();
        let mut hot = db.prepare(&format!(
            "SELECT row_key,CAST(json_set(json_remove(CAST(value_json AS TEXT),'$.revisions'),'$.body.text','') AS BLOB) FROM hot_store_rows {hot_hint} WHERE {HOT} AND {PROJECT}=?1 ORDER BY row_key LIMIT ?2"
        ))?;
        let mut found = hot.query(params![project, limit])?;
        while let Some(row) = found.next()? {
            rows.insert(("asks".into(), row.get(0)?), row.get(1)?);
        }
        if rows.len() as i64 >= limit { return ask_state_from_owned_rows(rows).map(Some); }
        if cold {
            let mut archived = db.prepare(&format!(
                "SELECT row_key,value_json,sha256 FROM asks_archive_rows {cold_hint} WHERE {COLD} AND {PROJECT}=?1 ORDER BY row_key LIMIT ?2"
            ))?;
            let mut found = archived.query(params![project, limit - rows.len() as i64])?;
            while let Some(row) = found.next()? {
                insert_cold_ask(db, &mut rows, row.get(0)?, row.get(1)?, row.get(2)?)?;
            }
        }
        if rows.len() as i64 >= limit { return ask_state_from_owned_rows(rows).map(Some); }

        let mut keyed = db.prepare_cached(
            "SELECT value_json FROM hot_store_rows WHERE store='asks' AND collection=?1 AND row_key=?2",
        )?;
        for key in ["lineage", "project_control", "routing"] {
            if let Some(bytes) = keyed.query_row(["state", key], |row| row.get(0)).optional()? {
                rows.insert(("state".into(), key.into()), bytes);
            }
        }
        let mut state = ask_state_from_owned_rows(rows)?;
        let mut related = BTreeSet::new();
        if let Some(id) = root { related.insert(id.to_owned()); }
        let mut sessions = BTreeSet::new();
        let mut receipts = BTreeSet::new();
        let mut attached = Rows::new();
        for ask in state.asks.values() {
            let reference = DelegationRef::new(host, &ask.ask_id)?;
            if let Some(record) = state.lineage.get(&reference) {
                if let ParentFact::Verified(parent) = &record.parent {
                    if parent.reference.host_id() == host { related.insert(parent.reference.id().to_owned()); }
                }
                for target in record.root.iter().chain(&record.follow_up) {
                    if target.host_id() == host { related.insert(target.id().to_owned()); }
                }
            }
            if let Some(current) = &ask.bounded_continuation.current {
                use super::continuation::{ChildKind, WakeCondition};
                if let Some(WakeCondition::Children { children, .. }) = &current.declaration.wake {
                    related.extend(children.iter().filter(|child| child.kind == ChildKind::Delegation)
                        .map(|child| child.id.clone()));
                }
            }
            if let Some(fence) = state.lineage.stop_fences.get(&reference_key(&reference)) {
                receipts.insert(format!("{}\u{1f}{}", fence.requested_by, fence.action_id));
            }
            sessions.insert(ask.target_cutex_session_id.clone());
            super::overview::attach_stall_recipient(db, &mut attached, ask)?;
        }
        for id in related {
            if state.asks.contains_key(&id) { continue; }
            let hot: Option<Vec<u8>> = keyed.query_row(["asks", &id], |row| row.get(0)).optional()?;
            let cold = if cold {
                db.prepare_cached("SELECT value_json,sha256 FROM asks_archive_rows WHERE collection='asks' AND row_key=?1")?
                    .query_row([&id], |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, String>(1)?))).optional()?
            } else { None };
            if let Some(bytes) = hot {
                attached.insert(("asks".into(), id.clone()), tree_summary(db, &bytes)?);
            }
            if let Some((bytes, digest)) = cold { insert_cold_ask(db, &mut attached, id, bytes, digest)?; }
        }
        for key in sessions {
            for collection in ["presence", "leases", "owner_offline"] {
                if let Some(bytes) = keyed.query_row([collection, &key], |row| row.get(0)).optional()? {
                    attached.insert((collection.into(), key.clone()), bytes);
                }
            }
        }
        for key in receipts {
            if let Some(bytes) = keyed.query_row(["actions", &key], |row| row.get(0)).optional()? {
                attached.insert(("actions".into(), key), bytes);
            }
        }
        let support = ask_state_from_owned_rows(attached)?;
        state.asks.extend(support.asks.iter().map(|(key, row)| (key.clone(), row.clone())));
        state.presence = support.presence;
        state.pauses = support.pauses;
        state.leases = support.leases;
        state.owner_offline = support.owner_offline;
        state.actions = support.actions;
        super::overview::attach_stall_deliveries(db, &mut state)?;
        Ok(Some(state))
    }).map(Option::flatten)
}

// Apply the hot query's projection to verified archive rows and directly
// referenced nodes. The tree consumes neither briefs nor revisions.
fn tree_summary(db: &Connection, bytes: &[u8]) -> rusqlite::Result<Vec<u8>> {
    db.prepare_cached("SELECT CAST(json_set(json_remove(CAST(?1 AS TEXT),'$.revisions'),'$.body.text','') AS BLOB)")?
        .query_row([bytes], |row| row.get(0))
}

fn insert_cold_ask(
    db: &Connection,
    rows: &mut Rows,
    id: String,
    bytes: Vec<u8>,
    digest: String,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        digest == super::sha256_hex(&bytes),
        "ask archive digest mismatch"
    );
    anyhow::ensure!(
        rows.insert(("asks".into(), id), tree_summary(db, &bytes)?).is_none(),
        "ask exists in both hot and archive; refusing ambiguity"
    );
    Ok(())
}

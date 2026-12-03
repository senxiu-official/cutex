//! Stopped-writer downgrade of continuation fields unknown to r298/r299.

use std::{path::Path, time::Duration};

use anyhow::{Context, Result};
use chrono::{DateTime, Days, Utc};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde_json::{json, Value};

use super::{AGENT_BUS, OUT_DIR};
use crate::asks::sha256_hex;

fn downgrade_reason(value: &mut Value) -> bool {
    if matches!(value.as_str(), Some("stall" | "quota")) {
        *value = json!("rounds");
        true
    } else {
        false
    }
}

fn downgrade_record(record: &mut Value) -> Result<bool> {
    if record.is_null() {
        return Ok(false);
    }
    let record = record
        .as_object_mut()
        .context("invalid continuation record")?;
    let mut changed = false;
    if record.get("state").and_then(Value::as_str) == Some("paused") {
        record.insert("state".into(), json!("limited"));
        changed = true;
    }
    if let Some(reason) = record.get_mut("limitReason") {
        changed |= downgrade_reason(reason);
    }
    if let Some(reason) = record
        .get_mut("limitNotice")
        .and_then(|notice| notice.get_mut("reason"))
    {
        changed |= downgrade_reason(reason);
    }
    let default = DateTime::<Utc>::default();
    let deadline = record
        .get("deadlineAt")
        .and_then(Value::as_str)
        .and_then(crate::asks::parse_time);
    if deadline.is_none_or(|at| at == default) {
        let started = record
            .get("startedAt")
            .and_then(Value::as_str)
            .and_then(crate::asks::parse_time)
            .context("continuation record has no usable startedAt")?;
        let deadline = started
            .checked_add_days(Days::new(1))
            .context("continuation deadline overflow")?;
        record.insert("deadlineAt".into(), json!(deadline));
        changed = true;
    }
    Ok(changed)
}

fn downgrade_ask(ask: &mut Value) -> Result<bool> {
    let Some(data) = ask
        .get_mut("boundedContinuation")
        .filter(|data| !data.is_null())
    else {
        return Ok(false);
    };
    let mut changed = false;
    if let Some(current) = data.get_mut("current") {
        changed |= downgrade_record(current)?;
    }
    if let Some(reason) = data.pointer_mut("/approval/reason") {
        changed |= downgrade_reason(reason);
    }
    if let Some(entries) = data.get_mut("actions").and_then(Value::as_array_mut) {
        for action in entries {
            if let Some(record) = action.pointer_mut("/receipt/continuation") {
                changed |= downgrade_record(record)?;
            }
        }
    }
    if let Some(resets) = data.get_mut("budgetResets").and_then(Value::as_array_mut) {
        for reset in resets {
            if let Some(reason) = reset.pointer_mut("/previousLimitNotice/reason") {
                changed |= downgrade_reason(reason);
            }
        }
    }
    Ok(changed)
}

fn retain_originals(displaced: &Path, originals: &Value) -> Result<()> {
    let name = format!(
        "continuations-{}.json",
        sha256_hex(&serde_json::to_vec(originals)?)
    );
    let path = displaced.join(OUT_DIR).join(&name);
    if path.exists() {
        let saved: Value = serde_json::from_slice(&std::fs::read(&path)?)?;
        anyhow::ensure!(
            &saved == originals,
            "rollback originals differ at {}",
            path.display()
        );
        return Ok(());
    }
    super::save(displaced, &name, originals)
}

struct Change {
    key: String,
    original: String,
    value: Vec<u8>,
    archived: bool,
}

fn table_exists(db: &Connection, name: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
        [name],
        |row| row.get(0),
    )?)
}

/// The rollback runner calls prepare after stopping writers. Hold one immediate
/// transaction across the hot and cold updates, including generation and digests.
pub(super) fn export(home: &Path, displaced: &Path) -> Result<usize> {
    let path = home
        .join(AGENT_BUS)
        .join(crate::management::v2::hot_store::DATABASE_FILE);
    if !path.is_file() {
        return export_legacy(home, displaced);
    }
    let mut db = Connection::open_with_flags(
        &path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    db.busy_timeout(Duration::from_secs(5))?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let meta = if table_exists(&tx, "hot_store_meta")? {
        tx.query_row(
            "SELECT generation,verified FROM hot_store_meta WHERE store='asks'",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, bool>(1)?)),
        )
        .optional()?
    } else {
        None
    };
    let has_archive = table_exists(&tx, "asks_archive_rows")?;
    let Some((generation, verified)) = meta else {
        anyhow::ensure!(!has_archive, "ask archive without hot-store metadata");
        drop(tx);
        return export_legacy(home, displaced);
    };
    anyhow::ensure!(
        verified,
        "ask store is unverified during continuation rollback export"
    );

    let mut changes = Vec::new();
    for (archived, query) in [
        (false, "SELECT row_key,value_json,NULL FROM hot_store_rows WHERE store='asks' AND collection='asks' ORDER BY row_key"),
        (true, "SELECT row_key,value_json,sha256 FROM asks_archive_rows WHERE collection='asks' ORDER BY row_key"),
    ] {
        if archived && !has_archive {
            continue;
        }
        let mut query = tx.prepare(query)?;
        let rows = query.query_map([], |row| Ok((
            row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?, row.get::<_, Option<String>>(2)?,
        )))?;
        for row in rows {
            let (key, bytes, digest) = row?;
            if archived {
                anyhow::ensure!(digest.as_deref() == Some(sha256_hex(&bytes).as_str()), "ask archive digest mismatch for {key}");
            }
            let mut ask: Value = serde_json::from_slice(&bytes).with_context(|| format!("read ask {key}"))?;
            if downgrade_ask(&mut ask).with_context(|| format!("export continuation of {key}"))? {
                changes.push(Change { key, original: String::from_utf8(bytes)?, value: serde_json::to_vec(&ask)?, archived });
            }
        }
    }
    if changes.is_empty() {
        return Ok(0);
    }
    let originals = json!(changes
        .iter()
        .map(|change| json!({
            "rowKey": change.key, "archived": change.archived, "valueJson": change.original,
        }))
        .collect::<Vec<_>>());
    retain_originals(displaced, &originals)?;
    for change in &changes {
        let affected = if change.archived {
            tx.execute("UPDATE asks_archive_rows SET value_json=?1,sha256=?2 WHERE collection='asks' AND row_key=?3",
                params![change.value, sha256_hex(&change.value), change.key])?
        } else {
            tx.execute("UPDATE hot_store_rows SET value_json=?1 WHERE store='asks' AND collection='asks' AND row_key=?2",
                params![change.value, change.key])?
        };
        anyhow::ensure!(affected == 1, "continuation export lost row {}", change.key);
    }
    let next = generation
        .checked_add(1)
        .context("ask generation overflow")?;
    tx.execute(
        "UPDATE hot_store_meta SET generation=?1 WHERE store='asks'",
        [next],
    )?;
    tx.commit()?;
    Ok(changes.len())
}

fn export_legacy(home: &Path, displaced: &Path) -> Result<usize> {
    let path = home.join("runtime/asks/asks-v1.json");
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error).context("read rollback asks JSON"),
    };
    let mut store: Value = serde_json::from_slice(&bytes)?;
    let mut count = 0;
    if let Some(asks) = store.get_mut("asks").and_then(Value::as_object_mut) {
        for ask in asks.values_mut() {
            count += usize::from(downgrade_ask(ask)?);
        }
    }
    if count != 0 {
        retain_originals(
            displaced,
            &json!({"legacyValueJson": String::from_utf8(bytes)?}),
        )?;
        crate::config::atomic::write_private_pretty_json_atomic(
            &path,
            &store,
            "rollback asks JSON",
        )?;
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::super::tests::temp;
    use super::*;
    use crate::asks::{
        continuation::{AttemptIdentity, Declaration, Wake, WakeBlocker},
        model::{CloseOutcome, ExecutionState},
        store::{tests::new_ask, AskStore},
    };
    use serde::Deserialize;

    // r298's enum variants and required record fields, from 7f7d640b.
    #[derive(Debug, PartialEq, Deserialize)]
    #[serde(rename_all = "camelCase")]
    enum Phase {
        Declared,
        Waiting,
        Ready,
        Resuming,
        Limited,
        Cancelled,
    }

    #[derive(Debug, PartialEq, Deserialize)]
    #[serde(rename_all = "camelCase")]
    enum LimitReason {
        Rounds,
        Elapsed,
    }

    #[allow(dead_code)]
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct LimitNotice {
        id: String,
        budget_epoch: u64,
        reason: LimitReason,
        owner: bool,
        director_session_id: Option<String>,
        enqueued: bool,
    }

    #[allow(dead_code)]
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct ContinuationRecord {
        state: Phase,
        revision: u64,
        budget_epoch: u64,
        round_number: u32,
        started_at: DateTime<Utc>,
        deadline_at: DateTime<Utc>,
        declaration: Declaration,
        running_attempt: Option<AttemptIdentity>,
        next_wake_at: Option<DateTime<Utc>>,
        blocked_reason: Option<WakeBlocker>,
        wake: Option<Wake>,
        limit_reason: Option<LimitReason>,
        limit_notice: Option<LimitNotice>,
        cancel_reason: Option<String>,
        reconciling: bool,
    }

    fn data(id: &str, state: &str, now: DateTime<Utc>) -> Value {
        let actor = json!({"kind":"owner"});
        let source = json!({"delegationId":id,"attemptId":format!("{id}#1"),
            "ownerSessionId":"cutex.target","runtimeGeneration":1,"parentTurnId":"turn-1"});
        let notice = json!({"id":format!("pause:{id}"),"budgetEpoch":1,"reason":"stall",
            "owner":true,"directorSessionId":null,"enqueued":true});
        // Intentionally omit deadlineAt to exercise the earlier stall build.
        let current = json!({"state":state,"revision":2,"budgetEpoch":1,"roundNumber":9,"startedAt":now,
            "declaration":{"source":source,"note":"stage","wake":null,"revision":1,"yieldedAt":now},
            "runningAttempt":null,"nextWakeAt":now,"wake":{"id":"wake","incrementsRound":true,"submission":{"kind":"unclaimed"}},
            "limitReason":"stall","limitNotice":notice,"cancelReason":null,"reconciling":false});
        json!({"current":current,"stages":[],"childFacts":[],
            "budgetResets":[{"actor":actor,"actionId":"previous","previousEpoch":1,"budgetEpoch":2,"at":now,"previousLimitNotice":notice}],
            "approval":{"id":format!("approval:{id}"),"delegationId":id,"budgetEpoch":1,
                "authorityEpoch":0,"directorSessionId":null,"revision":1,"digest":"fixture","reason":"quota","requestedAt":now,
                "briefPreview":"brief","progressPreview":null,"decision":null,"decisionNote":null,"decidedBy":null,"decidedAt":null},
            "actions":[{"actor":actor,"id":"historical","request":{"kind":"reset","request":{"actionId":"historical","expectedRevision":2}},
                "receipt":{"continuation":current,"replayed":false}}]})
    }

    fn check_export(row: &Value, state: Phase, now: DateTime<Utc>) {
        let data = &row["boundedContinuation"];
        let current =
            serde_json::from_value::<ContinuationRecord>(data["current"].clone()).unwrap();
        assert_eq!(current.state, state);
        assert_eq!(
            current.deadline_at,
            now.checked_add_days(Days::new(1)).unwrap()
        );
        assert_eq!(current.limit_reason, Some(LimitReason::Rounds));
        assert_eq!(current.limit_notice.unwrap().reason, LimitReason::Rounds);
        let receipt = serde_json::from_value::<ContinuationRecord>(
            data["actions"][0]["receipt"]["continuation"].clone(),
        )
        .unwrap();
        assert_eq!(receipt.state, current.state);
        assert_eq!(receipt.deadline_at, current.deadline_at);
        assert_eq!(data["approval"]["reason"], "rounds");
        assert_eq!(
            data["budgetResets"][0]["previousLimitNotice"]["reason"],
            "rounds"
        );
    }

    #[test]
    fn continuation_rollback_exports_hot_and_archived_asks_for_r298_and_r299() {
        for target in ["r298", "r299"] {
            let home = temp(target);
            let store = AskStore::at_runtime(home.join("runtime"));
            let old = DateTime::parse_from_rfc3339("2026-10-23T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc);
            let now = old.checked_add_days(Days::new(2)).unwrap();
            let (hot, cold, other) = store
                .with_state(|state| {
                    let hot = state
                        .create_ask(new_ask("hot", "retained"), now)
                        .unwrap()
                        .0
                        .ask_id;
                    let cold = state
                        .create_ask(new_ask("cold", "retained"), old)
                        .unwrap()
                        .0
                        .ask_id;
                    let other = state
                        .create_ask(new_ask("other", "unmodified"), now)
                        .unwrap()
                        .0
                        .ask_id;
                    let archived = state.asks.get_mut(&cold).unwrap();
                    archived.execution = ExecutionState::Cancelled;
                    archived.closed = Some(CloseOutcome::Abandoned);
                    archived.closed_at = Some(crate::asks::now_rfc3339(old));
                    archived.bounded_continuation =
                        serde_json::from_value(data(&cold, "cancelled", old)).unwrap();
                    state.asks.get_mut(&hot).unwrap().bounded_continuation =
                        serde_json::from_value(data(&hot, "paused", now)).unwrap();
                    state.notices.clear();
                    (hot, cold, other)
                })
                .unwrap();
            assert_eq!(store.archive_before(Some(now), now).unwrap().asks, 1);
            let db_path = home
                .join(AGENT_BUS)
                .join(crate::management::v2::hot_store::DATABASE_FILE);
            let ask = |id: &str| ("asks".to_string(), id.to_string());
            let before = crate::asks::archive::history_rows(&db_path).unwrap();
            assert!(serde_json::from_value::<ContinuationRecord>(
                serde_json::from_slice::<Value>(&before[&ask(&hot)]).unwrap()
                    ["boundedContinuation"]["current"]
                    .clone()
            )
            .is_err());
            let displaced = home.join("displaced");
            assert_eq!(
                super::super::prepare(&home, &displaced, target)
                    .unwrap()
                    .len(),
                1
            );
            assert!(super::super::prepare(&home, &displaced, target)
                .unwrap()
                .is_empty());
            let after = crate::asks::archive::history_rows(&db_path).unwrap();
            check_export(
                &serde_json::from_slice(&after[&ask(&hot)]).unwrap(),
                Phase::Limited,
                now,
            );
            check_export(
                &serde_json::from_slice(&after[&ask(&cold)]).unwrap(),
                Phase::Cancelled,
                old,
            );
            assert_eq!(before[&ask(&other)], after[&ask(&other)]);
            for (key, bytes) in &before {
                if key != &ask(&hot) && key != &ask(&cold) {
                    assert_eq!(&after[key], bytes, "unrelated row {key:?}");
                }
            }
            let files = std::fs::read_dir(displaced.join(OUT_DIR))
                .unwrap()
                .collect::<std::io::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(files.len(), 1);
            let saved: Value =
                serde_json::from_slice(&std::fs::read(files[0].path()).unwrap()).unwrap();
            assert_eq!(saved.as_array().unwrap().len(), 2);
            for row in saved.as_array().unwrap() {
                assert_eq!(
                    row["valueJson"].as_str().unwrap().as_bytes(),
                    before[&ask(row["rowKey"].as_str().unwrap())]
                );
            }
            std::fs::remove_dir_all(home).unwrap();
        }
    }

    #[test]
    fn continuation_rollback_exports_legacy_json_that_lacks_a_deadline() {
        let home = temp("continuation-legacy");
        let now = Utc::now();
        let path = home.join("runtime/asks/asks-v1.json");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let original = serde_json::to_vec(&json!({
            "asks": {"a": {"boundedContinuation": data("a", "paused", now)}}, "unrelated": "kept",
        }))
        .unwrap();
        std::fs::write(&path, &original).unwrap();
        let displaced = home.join("displaced");
        super::super::prepare(&home, &displaced, "r298").unwrap();
        let exported: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(exported["unrelated"], "kept");
        check_export(&exported["asks"]["a"], Phase::Limited, now);
        std::fs::remove_dir_all(home).unwrap();
    }
}

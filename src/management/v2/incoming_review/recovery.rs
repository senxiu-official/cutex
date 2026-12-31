use super::*;

pub fn reconcile_startup() -> anyhow::Result<()> {
    let store = Store::open_default()?;
    for (session, review) in store.unfinished_reverts()? {
        let result = (|| -> anyhow::Result<()> {
            let lane = crate::management::v2::server::cutex_request_lock(&session)?;
            let _reservation = lane.reserve()?;
            let Some(current) = store.read_review(&session, Some(&review.revert_review_id))? else { return Ok(()) };
            match current.phase {
                Phase::Committing => { recover(&store, &session, current)?; }
                Phase::Committed => { store.resume_memory(&session,current)?; }
                Phase::Closed => {
                    let closed=store.resume_memory(&session,current)?;
                    if closed.close_receipt.is_none(){super::api::close_pause(&store, &session, closed)?;}
                }
                _ => {}
            }
            Ok(())
        })();
        if let Err(error) = result {
            eprintln!("cutex incoming review recovery for {session}: {error:#}");
        }
    }
    Ok(())
}

pub fn recover(store: &Store, session_id: &str, review: Review) -> anyhow::Result<Review> {
    if review.phase != Phase::Committing {
        return Ok(review);
    }
    let Some((preview, confirm)) = review.preview.as_ref().zip(review.confirm.as_ref()) else {
        return Ok(review);
    };
    let Some(row) = crate::session::store::shared_session_row(session_id)? else {
        return Ok(review);
    };
    if row.app_server_thread_id() != Some(preview.thread_id.as_str()) {
        return Ok(review);
    }
    let runtime = crate::config::paths::runtime_dir()?;
    let mut matches = Vec::new();
    if let Some(claude) = &row.claude_session {
        let root = claude.state_dir.join("session-operations");
        visit(&root, |path| {
            if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
                return;
            }
            let Some(value) = read(path) else { return };
            // Older Claude adapters cannot stamp a review identity. Match
            // only a completed operation inside this session's verified state
            // directory, with the entire preview and a receipt created after
            // this serialized confirmation reserved the suffix.
            if value["state"] == "completed" && value["historyCommitted"] == true
                && value["rewindFilesRequested"].as_bool().unwrap_or(false) == confirm.rewind_files
                && review.committing_at.is_some_and(|at| modified_after(path, at))
                && matches_preview(&value, &review, preview, "beforeTurnId")
            {
                matches.push(("claude/thread/revert", path.to_path_buf(), value));
            }
        })?;
    } else {
        visit(&runtime.join("history-reverts"), |path| {
            let receipt = path.join("receipt.json");
            let Some(value) = read(&receipt) else { return };
            if value["revertReviewId"] != review.revert_review_id || value["cutexSessionId"] != session_id {
                return;
            }
            if let Some(dsh) = &row.dsh_session {
                if value["status"] == "completed" && value["nativeSessionId"].as_str() == dsh.native_session_id.as_deref()
                    && matches_preview(&value, &review, preview, "revertedBeforeTurnId")
                {
                    matches.push(("dsh/thread/revert", receipt, value));
                }
            } else if value["status"] == "complete" && matches_preview(&value, &review, preview, "beforeTurnId") {
                let method = if value["nativeMethod"] == "thread/rollback" { "thread/rollback" } else { "thread/revert" };
                matches.push((method, receipt, value));
            }
        })?;
    }
    if matches.len() != 1 {
        return Ok(review);
    }
    let (method, path, facts) = matches.pop().expect("one matching receipt");
    let backup = facts.get("backupPath").or_else(|| facts.get("backup")).cloned().unwrap_or(Value::Null);
    let removed = facts["removedTurnIds"].clone();
    let mut result = json!({
        "cutexSessionId": session_id, "threadId": preview.thread_id,
        "revertedBeforeTurnId": review.before_turn_id, "removedTurnIds": removed,
        "removedTurns": removed.as_array().map_or(0, Vec::len), "live": facts["live"].as_bool().unwrap_or(false),
        "runtimeRestarted": false, "runtimePid": row.runtime_pid, "runtimeGeneration": row.runtime_generation,
        "actionId": facts["actionId"], "backupPath": backup, "receiptPath": path,
        "native": {"method": method, "result": facts}, "recovered": true
    });
    if matches!(method, "dsh/thread/revert" | "claude/thread/revert") {
        result["runtimeState"] = json!(if row.runtime_pid.is_some() { "online" } else { "offline" });
        result["warnings"] = json!([{"code":"revert_receipt_recovered",
            "message":"History completion was recovered from the runtime receipt. Runtime restart was not verified."}]);
    }
    let retained = review.confirmed_sources.iter().filter(|source| {
        removed.as_array().is_some_and(|ids| ids.contains(&source.source["turnId"]))
    }).cloned().collect();
    crate::memory::store::history::plan::complete(session_id,&review,&mut result);
    let _=crate::memory::store::history::plan::retire(session_id,&preview.thread_id,&preview.removed_turn_ids,result["actionId"].as_str());
    let session = store.finish_confirm(session_id, &review.revert_review_id, &confirm.action_id, result, retained)?;
    let removed_turns = preview.removed_turn_ids.as_slice();
    crate::asks::lifecycle::mark_reverted_default(session_id, removed_turns);
    crate::notes::mark_reverted_default(session_id, removed_turns);
    super::api::publish_change(session_id, json!({"change":"review","revertReviewId":review.revert_review_id}));
    Ok(session)
}

fn matches_preview(facts: &Value, review: &Review, preview: &Preview, before_key: &str) -> bool {
    let Some(removed) = facts["removedTurnIds"].as_array() else { return false };
    facts["threadId"] == preview.thread_id
        && facts[before_key] == review.before_turn_id
        && facts["actionId"].as_str().is_some_and(valid_id)
        && removed.len() == preview.removed_turn_ids.len()
        && preview.removed_turn_ids.iter().all(|key| removed.iter().any(|value| value == key))
}

fn modified_after(path: &Path, at: chrono::DateTime<chrono::Utc>) -> bool {
    std::fs::metadata(path).and_then(|meta| meta.modified())
        .is_ok_and(|modified| chrono::DateTime::<chrono::Utc>::from(modified) >= at)
}

fn read(path: &Path) -> Option<Value> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

fn visit(path: &Path, mut visitor: impl FnMut(&Path)) -> anyhow::Result<()> {
    let paths = match std::fs::read_dir(path) {
        Ok(paths) => paths,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for item in paths {
        visitor(&item?.path());
    }
    Ok(())
}

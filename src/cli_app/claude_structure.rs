//! Claude structural operations use the adapter's native-session journal,
//! with the same cutex input lock and durable roster as Codex operations.
use anyhow::{ensure, Context};
use cutex::management::control_plane::HumanManagementPrincipal;
use cutex::management::v2::managed_worktrees;
use cutex::management::v2::session_coordination::{OperationLane, OperationReservation};
use cutex::management::v2::session_fork::{default_fork_name, SessionForkRequest};
use cutex::management::v2::user_input::UserInputExecutionError;
use cutex::session::model::CutexSessionRecord;
use serde_json::{json, Value};

#[path = "claude_fork_receipt.rs"]
mod fork_receipt;

fn failure(code: &str, error: anyhow::Error) -> UserInputExecutionError {
    use cutex::app_server::client::AppServerClientError;
    let details = match error.downcast_ref::<AppServerClientError>() {
        Some(AppServerClientError::Rpc(error)) => error.data.clone().unwrap_or_else(|| json!({})),
        _ => json!({}),
    };
    let uncertain = match error.downcast_ref::<AppServerClientError>() {
        Some(AppServerClientError::Timeout { .. } | AppServerClientError::Disconnected(_)
            | AppServerClientError::Transport(_)) => true,
        Some(AppServerClientError::Rpc(error)) => error.data.as_ref()
            .and_then(|data| data.get("outcomeUnknown")).and_then(Value::as_bool) == Some(true),
        _ => false,
    };
    UserInputExecutionError {
        stage: "route".into(),
        code: code.into(),
        message: format!("{error:#}"),
        retryable: false,
        details,
        outcome_unknown: uncertain,
    }
}

fn restart_report(runtime: &Value) -> (bool, Vec<Value>) {
    let restarted = matches!(runtime["state"].as_str(), Some("waiting" | "working"))
        && runtime["connectionId"].as_str().is_some();
    let warnings = if runtime["state"] == "failed" {
        vec![json!({"code": "claude_runtime_restart_failed",
            "message": "History changed successfully, but the Claude runtime could not restart. Inspect the runtime and start it explicitly; do not repeat the history operation.",
            "runtimeState": "failed", "restartError": runtime["restartError"]})]
    } else {
        Vec::new()
    };
    (restarted, warnings)
}

pub(super) fn revert(
    record: &CutexSessionRecord,
    before: &str,
    rewind_files: bool,
) -> Result<Value, UserInputExecutionError> {
    let mut mutation_sent = false;
    let mut run = || -> anyhow::Result<Value> {
        let id = &record.cutex_session_id;
        let input_lock = super::app_server_user_input::session_input_lock(id)?;
        let guard = input_lock
            .lock()
            .map_err(|_| anyhow::anyhow!("session input lock poisoned"))?;
        let result = cutex::runtime::claude::structure::request_before_mutation(
            id,
            "claude/thread/revert",
            revert_params(before, rewind_files),
            |_| {
                mutation_sent = true;
                Ok(())
            },
        )?;
        drop(guard);
        // Bootstrap's latestTokenUsage / latestPlan must not describe a removed turn.
        let removed: Vec<&str> = result["removedTurnIds"].as_array().into_iter().flatten()
            .filter_map(Value::as_str).collect();
        if let Err(error) = cutex::management::v2::claude_token_usage::forget_removed_turns(id, &removed) {
            eprintln!("Claude latest token usage for {id} not reset after revert: {error:#}");
        }
        if let Err(error) = cutex::management::v2::claude_plan::forget_removed_turns(id, &removed) {
            eprintln!("Claude latest plan for {id} not reset after revert: {error:#}");
        }
        super::session_history::forget_reverted_activity(id, &removed);
        refresh_observer(record, &result["runtime"])?;
        let current = cutex::session::store::load_cutex_session_store()?;
        let generation = current
            .sessions
            .get(id)
            .context("reverted session disappeared")?
            .runtime_generation;
        Ok(revert_response(record, before, generation, result))
    };
    let result = run();
    result.map_err(|error| {
        let reviewing = cutex::management::v2::history_revert::current_review_id().is_some();
        if (!mutation_sent && error.root_cause().to_string()=="memory_rewind_overlap") || matches!(
            error.downcast_ref::<cutex::app_server::client::AppServerClientError>(),
            Some(cutex::app_server::client::AppServerClientError::Rpc(rpc))
                if rpc.code == -32009 && rpc.message=="memory_rewind_overlap"
        ) {
            return failure("memory_rewind_overlap", error);
        }
        let adapter_refused_before_revert = matches!(
            error.downcast_ref::<cutex::app_server::client::AppServerClientError>(),
            Some(cutex::app_server::client::AppServerClientError::Rpc(rpc)) if rpc.code == -32009
                && matches!(rpc.message.as_str(),
                    "finish or explicitly clear queued inputs and notes before changing session history"
                    | "interrupt the active turn before changing session history")
        );
        if reviewing && (!mutation_sent || adapter_refused_before_revert) {
            let mut refusal = failure("history_revert_refused", error);
            // A timeout in adapter preparation did not send a revert.
            refusal.outcome_unknown = false;
            refusal.retryable = adapter_refused_before_revert;
            refusal
        } else {
            failure("history_revert_failed", error)
        }
    })
}

/// `claude/thread/revert` params: `rewindFiles` (the adapter restores the
/// files from Claude Code's checkpoint of the first removed turn) is sent only
/// when requested, so adapters before claude-r8's file rewind never see it.
fn revert_params(before: &str, rewind_files: bool) -> Value {
    if rewind_files {
        json!({"beforeTurnId": before, "rewindFiles": true})
    } else {
        json!({"beforeTurnId": before})
    }
}

/// `cutex/session/history/revert` result (`sessionHistoryRevertResult`,
/// Claude branch) around the adapter's `claude/thread/revert` receipt.
fn revert_response(record: &CutexSessionRecord, before: &str, generation: u64, result: Value) -> Value {
    let (restarted, mut warnings) = restart_report(&result["runtime"]);
    if result["memoryProtection"]["externalWritesGuaranteed"]==false{
        warnings.push(json!({"code":"memory_rewind_external_writes","message":"External writes during the file rewind window cannot be guaranteed."}));
        if result["memoryProtection"]["status"]=="pending"{
            warnings.push(json!({"code":"memory_rewind_pending","message":"Check uncertain files and their snapshots in project memory history."}));
        }
    }
    if result["rewindFilesBlockedReason"].is_string(){
        warnings.push(json!({"code":"memory_rewind_unavailable","message":"File rewind was skipped because project memory protection was unavailable."}));
    }
    json!({
        "cutexSessionId": record.cutex_session_id, "threadId": record.app_server_thread_id(),
        "revertedBeforeTurnId": before, "removedTurnIds": result["removedTurnIds"],
        "removedTurns": result["removedTurnIds"].as_array().map(Vec::len).unwrap_or(0),
        "live": record.runtime_pid.is_some(), "runtimeRestarted": restarted,
        "runtimeState": result["runtime"]["state"], "warnings": warnings,
        "runtimePid": record.runtime_pid, "runtimeGeneration": generation,
        "actionId": result["actionId"], "backupPath": result["backupPath"],
        "receiptPath": result["receiptPath"], "native": {"method": "claude/thread/revert", "result": result}
    })
}

/// Fork facts for the management layer (`session_fork::fork_result`), which
/// passes `warnings` (the source runtime's restart outcome) through.
fn fork_facts(source: &CutexSessionRecord, id: &str, thread: &str, name: &str, facts: &Value) -> Value {
    let (_, warnings) = restart_report(&facts["sourceRuntime"]);
    json!({"newCutexSessionId": id, "sourceThreadId": source.app_server_thread_id(),
        "threadId": thread, "forkedThroughTurnId": facts["forkedThroughTurnId"], "name": name,
        "warnings": warnings})
}

/// A new identity may use another account, while an in-place switch remains frozen.
fn fork_template(
    source: &CutexSessionRecord,
    target: Option<&cutex::profiles::model::StoredAccount>,
) -> anyhow::Result<CutexSessionRecord> {
    let mut record = source.clone();
    if let Some(target) = target {
        let binding = record
            .claude_session
            .as_mut()
            .context("Claude source missing")?;
        ensure!(cutex::runtime::claude::adapter_features(&binding.deployment.adapter_source)["forkProfileDefaults"]==true,
            "cross-profile fork requires a Claude runtime with forkProfileDefaults; install and repin the source to the new Claude runtime first");
        let registry = cutex::runtime::claude_accounts::load()?;
        let source_account = cutex::runtime::claude_accounts::session_account_id(&registry, source);
        let target_account = target
            .claude_account
            .as_deref()
            .unwrap_or(cutex::runtime::claude_accounts::DEFAULT_ACCOUNT_ID);
        if source_account.as_deref() != Some(target_account) {
            let selected = cutex::runtime::claude::ClaudeDeployment::selected()?;
            let (_, home) = cutex::runtime::claude_accounts::home_for_profile(
                Some(&target.name),
                &selected.claude_home,
            )?;
            binding.deployment.claude_home = home;
        }
        let config = cutex::config::store::load_codez_config_checked()?;
        let defaults = config.new_session_defaults.get(&target.name);
        binding.model = defaults
            .and_then(|d| d.model.clone())
            .unwrap_or_else(|| target.options.claude.model.clone());
        binding.effort = match defaults.and_then(|d| d.reasoning.as_deref()) {
            Some(effort) => cutex::profiles::appearance::ClaudeEffort::parse(effort)?,
            None => target.options.claude.effort,
        };
        ensure!(
            !binding.model.trim().is_empty(),
            "target Claude profile has no model"
        );
        record.profile = Some(target.name.clone());
        record.model_defaults = Some(binding.model.clone());
        record.reasoning_defaults = binding.effort.map(|e| e.as_str().to_string());
    }
    Ok(record)
}

fn fork_history_facts(
    source_home: &std::path::Path,
    target_home: &std::path::Path,
    native: &str,
    empty: bool,
) -> anyhow::Result<(Option<u64>, bool, Option<Value>)> {
    // Same-account forks retain their native transcript; size inspection is
    // optional and must not create an orphan after the SDK already forked.
    let account_changes = source_home != target_home
        && match (source_home.canonicalize(), target_home.canonicalize()) {
            (Ok(source), Ok(target)) => source != target,
            _ => true,
        };
    let inspect = || -> anyhow::Result<u64> {
        match cutex::runtime::claude::fork_history::locate_fork_transcript(source_home, native)? {
            Some(transcript) if account_changes => {
                use cutex::runtime::claude::fork_history::{confirmed_fork_copy,copy_fork_history};
                if let Some(size)=confirmed_fork_copy(source_home,target_home,native,&transcript)? {
                    return Ok(size);
                }
                Ok(copy_fork_history(source_home,target_home,native,&transcript)?.total_bytes)
            }
            Some(transcript) => cutex::runtime::claude::fork_history::measure_fork_history(source_home, native, &transcript),
            None if empty => Ok(0),
            None => anyhow::bail!("forked transcript is missing"),
        }
    };
    if account_changes { return Ok((Some(inspect()?), true, None)); }
    let (bytes, warning)=cutex::session::fork::optional_history_bytes(inspect());
    Ok((bytes, false, warning))
}

pub(super) fn fork<'lane>(
    principal: &HumanManagementPrincipal,
    scope: &str,
    source: &CutexSessionRecord,
    request: &SessionForkRequest,
    target_profile: Option<&cutex::profiles::model::StoredAccount>,
    source_reservation: (&'lane OperationLane, OperationReservation<'lane>),
) -> Result<Value, UserInputExecutionError> {
    if request.worktree.is_some()
        && !source.claude_session.as_ref().is_some_and(|binding| {
            cutex::runtime::claude::adapter_features(&binding.deployment.adapter_source)["forkWorktreeCwd"]
                == true
        })
    {
        return Err(managed_worktrees::error(
            "worktree_runtime_unsupported",
            "the source Claude runtime does not support a worktree cwd for forks",
            false,
        ));
    }
    let run = || -> anyhow::Result<Value> {
        ensure!(!source.is_retired(), "restore the archived agent before forking");
        use cutex::management::v2::request_idempotency::{
            claude_fork_jobs::Intent, request_idempotency_repository,
        };
        let repo = request_idempotency_repository()?;
        let previous = repo.claude_fork_job(&source.cutex_session_id)?;
        let automatic = request.resume_target.as_deref();
        let legacy = request.recover_claude_receipt.as_deref();
        let recovering = automatic.is_some() || legacy.is_some();
        let saved = if let Some(target) = automatic {
            let job = previous.as_ref().context("fork reservation not found")?;
            ensure!(
                job.intent.target == target
                    && job.intent.request.request_id == request.request_id
                    && job.intent.matches(request),
                "fork reservation changed"
            );
            Some(&job.intent)
        } else {
            None
        };
        let root = cutex::config::paths::runtime_dir()?.join("claude/sessions");
        if let Some(job) = &previous {
            if let Some(result) = &job.result {
                if job.intent.matches(request) && (automatic.is_some() || legacy.is_some() || job.recent()) {
                    let child = cutex::session::store::shared_session_row(&job.intent.target)?;
                    if child.as_ref().is_some_and(|row| {
                        !row.is_retired() && row.app_server_thread_id() == Some(job.intent.thread.as_str())
                    }) {
                        return Ok(result.clone());
                    }
                    ensure!(!recovering, "the previous fork is no longer active");
                }
            } else {
                ensure!(
                    automatic.is_some(),
                    "A Claude fork is still being registered for this source. Do not submit it again."
                );
            }
        }
        let original = source.claude_session.as_ref().context("Claude source missing")?;
        let roster = cutex::memory::load_agent_management_directory()?;
        let project = cutex::memory::project_for_session(&roster, &source.cutex_session_id)
            .map(|p| p.as_str().to_string());
        if let Some(saved) = saved {
            ensure!(
                saved.project == project,
                "source project changed while the fork was pending"
            );
        }
        let recovered = if recovering {
            // Check process identity before scanning. Once the adapter exits
            // no receipt from that process can arrive after this scan.
            let exited = saved
                .and_then(|job| job.adapter.as_ref())
                .is_some_and(|a| a.exited());
            let receipt = fork_receipt::find(&original.state_dir, legacy, automatic);
            if exited && !receipt.as_ref().is_ok_and(|v| v["state"] == "completed") {
                repo.discard_claude_fork(&source.cutex_session_id, automatic.unwrap())?;
                anyhow::bail!("Claude adapter exited without a completed fork receipt");
            }
            let facts = receipt?;
            if let Some(saved) = saved {
                if facts["state"] == "failed"
                    && facts["sourceThreadId"] == saved.source_thread
                    && facts["targetThreadId"] == saved.thread
                {
                    repo.discard_claude_fork(&saved.source, &saved.target)?;
                    anyhow::bail!("Claude reported fork failure")
                }
            }
            Some(facts)
        } else {
            None
        };
        let mut template = fork_template(source, target_profile)?;
        let binding = template
            .claude_session
            .as_mut()
            .context("Claude source missing")?;
        let selected = if recovering {
            None
        } else {
            super::session_fork::resolve_fork_overrides(
                request,
                target_profile,
                source.profile.as_deref(),
                Some(&binding.model),
                binding.effort.map(|effort| effort.as_str()),
            )?
        };
        let explicit = selected.is_some();
        if let Some((model, effort)) = selected {
            binding.model = model;
            binding.effort = effort
                .as_deref()
                .map(cutex::profiles::appearance::ClaudeEffort::parse)
                .transpose()
                .map_err(|error| failure("fork_reasoning_unavailable", error))?
                .flatten();
            template.model_defaults = Some(binding.model.clone());
            template.reasoning_defaults = binding.effort.map(|effort| effort.as_str().into());
        }
        let (id, thread) = match recovered.as_ref() {
            Some(facts) => fork_receipt::validate(source, &mut template, &root, facts, saved)?,
            None => (
                format!("cutex.{}", uuid::Uuid::new_v4()),
                uuid::Uuid::new_v4().to_string(),
            ),
        };
        let target = root.join(&id);
        let path = cutex::session::store::cutex_sessions_path()?;
        let store = cutex::session::store::load_cutex_session_store()?;
        if let Some(facts) = &recovered {
            let native = facts["nativeSessionId"].as_str().unwrap();
            let in_roster = roster.agents.keys().any(|key| key.as_str() == id);
            ensure!(
                !in_roster
                    || (automatic.is_some()
                        && store
                            .sessions
                            .values()
                            .any(|record| fork_receipt::same_child(record, &id, &thread, native, &target))),
                "Claude fork identity is already present in the roster"
            );
            for row in store
                .sessions
                .values()
                .filter(|row| fork_receipt::overlaps(row, &id, &thread, native, &target))
            {
                ensure!(
                    automatic.is_some()
                        && fork_receipt::same_child(row, &id, &thread, native, &target)
                        && cutex::session::fork::load(&id)
                            .is_some_and(|p| p.source_session_id == source.cutex_session_id),
                    "Claude receipt target is already registered"
                );
            }
            if automatic.is_none() {
                ensure!(
                    cutex::session::fork::load(&id).is_none(),
                    "Claude receipt has already been used"
                );
            }
        }
        let taken = |name: &str| {
            store
                .sessions
                .values()
                .filter(|r| r.cutex_session_id != id)
                .any(|r| {
                    r.formal_agent_name.as_deref() == Some(name)
                        || cutex::session::metadata::cutex_session_presented_name(r) == name
                })
        };
        let name = saved
            .map(|v| v.name.clone())
            .or_else(|| request.name.clone())
            .unwrap_or_else(|| {
                default_fork_name(
                    &cutex::session::metadata::cutex_session_presented_name(source),
                    taken,
                )
            });
        ensure!(!taken(&name), "an agent named {name} already exists");
        let (mut worktree, source_operation) = if recovering {
            (None, source_reservation.1)
        } else {
            super::session_fork::prepare_fork_worktree(scope, source, request, &name, source_reservation)?
        };
        let input_lock = super::app_server_user_input::session_input_lock(&source.cutex_session_id)?;
        let guard = input_lock
            .lock()
            .map_err(|_| anyhow::anyhow!("session input lock poisoned"))?;
        let mut params = json!({"lastTurnId": request.after_turn_id, "targetThreadId": thread, "targetStateDir": target, "name": name});
        if let Some(worktree) = &mut worktree {
            template.cwd = worktree.cwd().to_string_lossy().into_owned();
            params["targetCwd"] = json!(&template.cwd);
        }
        if target_profile.is_some() || explicit {
            let session = template.claude_session.as_ref().unwrap();
            params["launchDefaults"] =
                json!({"model":session.model,"effort":session.effort.map(|e|e.as_str())});
        }
        let dest = template.claude_session.as_ref().unwrap();
        let mut intent = Intent {
            source: source.cutex_session_id.clone(),
            source_cwd: Some(source.cwd.clone()),
            adapter: None,
            source_thread: original.thread_id.clone(),
            source_profile: source.profile.clone(),
            source_home: original.deployment.claude_home.clone(),
            target: id.clone(),
            thread: thread.clone(),
            target_home: dest.deployment.claude_home.clone(),
            cwd: template.cwd.clone(),
            name: name.clone(),
            model: dest.model.clone(),
            effort: dest.effort.map(|e| e.as_str().to_owned()),
            project,
            request: request.clone(),
        };
        let facts = if let Some(facts) = recovered {
            if automatic.is_none() {
                repo.reserve_claude_fork(&intent)?;
            }
            facts
        } else {
            let mut reserved = false;
            let response = cutex::runtime::claude::structure::request_before_mutation(
                &source.cutex_session_id,
                "claude/thread/fork",
                params,
                |pid| {
                    intent.adapter = Some(cutex::management::v2::request_idempotency::claude_fork_jobs::AdapterIdentity::capture(pid));
                    if let Some(worktree) = &mut worktree {
                        managed_worktrees::mark_native_started(worktree)?;
                    }
                    repo.reserve_claude_fork(&intent)?;
                    reserved = true;
                    Ok(())
                },
            );
            match response {
                Ok(value) => value,
                Err(error) => {
                    let error = failure("session_fork_failed", error);
                    if reserved && !error.outcome_unknown && !target.exists() {
                        repo.discard_claude_fork(&source.cutex_session_id, &id)?;
                    }
                    return Err(error.into());
                }
            }
        };
        ensure!(
            facts["threadId"] == thread && facts["sourceThreadId"] == original.thread_id,
            "Claude fork returned a different binding"
        );
        if worktree.is_some() {
            ensure!(
                facts["cwd"].as_str() == Some(&template.cwd),
                "Claude did not persist the requested worktree cwd"
            );
        }
        drop(guard);
        if !recovering {
            refresh_observer(source, &facts["sourceRuntime"])?;
        }
        let record = cutex::runtime::claude::structure::fork_record_with_creator(
            &template,
            &id,
            &name,
            &facts,
            Some(cutex::session::model::SessionCreatedBy::Owner),
        )?;
        let source_home = &source.claude_session.as_ref().unwrap().deployment.claude_home;
        let target_home = &record.claude_session.as_ref().unwrap().deployment.claude_home;
        let native = facts["nativeSessionId"]
            .as_str()
            .context("fork omitted native session id")?;
        let (copied, cold_cache, size_warning) = fork_history_facts(source_home, target_home, native, facts["forkedThroughTurnId"].is_null())
            .with_context(||format!("fork {id} native session {native} exists at {}; transcript transfer incomplete; source copy preserved",target.display()))?;
        let origin = cutex::session::fork::ForkOrigin {
            source_session_id: source.cutex_session_id.clone(),
            source_profile: source.profile.clone(),
            target_profile: record.profile.clone(),
            history_bytes: copied.unwrap_or(0),
            cold_cache,
        };
        if let Some(existing) = cutex::session::fork::load(&id) {
            ensure!(
                automatic.is_some() && existing.source_session_id == origin.source_session_id,
                "fork provenance already exists"
            );
        } else {
            cutex::session::fork::save_with_reminder(&id, &origin, request.reminder_policy)?;
        }
        cutex::session::store::with_locked_session_rows(&path, |rows| {
            let mut installed = false;
            for (_, row) in rows.sessions() {
                if fork_receipt::overlaps(row, &id, &thread, native, &target) {
                    ensure!(
                        automatic.is_some() && fork_receipt::same_child(row, &id, &thread, native, &target),
                        "Claude fork identity is already owned"
                    );
                    installed = true;
                }
            }
            if installed {
                return Ok(());
            }
            ensure!(
                !rows
                    .sessions()
                    .any(|(_, r)| r.formal_agent_name.as_deref() == Some(&name)),
                "agent name changed during fork"
            );
            rows.insert_session(id.clone(), record.clone());
            rows.commit().map(drop)
        })
        .with_context(|| {
            format!(
                "fork projection saved at {}; durable registration incomplete",
                target.display()
            )
        })?;

        // The child projection and durable identity exist. Import takes the
        // host authority fence, so it must run outside the source lane.
        drop(source_operation);
        if source.agent_enabled {
            import_and_assign(principal, source, &id, &name).with_context(|| {
                format!("fork {id} exists; roster import or project assignment incomplete")
            })?;
        }
        cutex::notify::session::session(
            &thread,
            cutex::notify::session::Change::Set(
                cutex::config::store::load_codez_config_checked()?.new_session_notification,
            ),
        )?;
        let mut result = fork_facts(source, &id, &thread, &name, &facts);
        result["profile"] = json!(record.profile);
        result["sourceProfile"] = json!(source.profile);
        result["historyBytes"] = json!(copied);
        if let Some(warning) = size_warning {
            let warnings = result["warnings"]
                .as_array_mut()
                .expect("fork facts include warnings");
            warnings.push(warning);
        }
        result["coldCache"] = json!(origin.cold_cache);
        result["forkBoundaryNote"] = json!(origin.boundary_note());
        repo.finish_claude_fork(&source.cutex_session_id, &id, &result)?;
        Ok(result)
    };
    run().map_err(|error| match error.downcast::<UserInputExecutionError>() {
        Ok(error) => error,
        Err(error) => failure("session_fork_failed", error),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_profile_fork_succeeds_when_history_measurement_fails() {
        let missing=std::env::temp_dir().join(format!("fork-unmeasurable-{}",uuid::Uuid::new_v4()));
        let native=uuid::Uuid::new_v4().to_string();
        let (bytes,cold_cache,warning)=fork_history_facts(&missing,&missing,&native,false).expect("same-account fork must continue after measurement failure");
        assert!(bytes.is_none()); assert!(!cold_cache);
        assert_eq!(warning.unwrap()["code"],"fork_history_size_unavailable");
        assert!(fork_history_facts(&missing,&missing.join("another-account"),&native,false).is_err(),"cross-account history transfer is still required");
    }

    #[test]
    fn structural_rpc_failure_preserves_recovery_receipt_and_uncertainty() {
        use cutex::app_server::client::AppServerClientError;
        for unknown in [false, true] {
            let receipt = json!({"historyCommitted": true, "outcomeUnknown": unknown,
                "reason": "projectionFailed", "actionId": "history-action",
                "receiptPath": "private/session-operations/history-action.json",
                "backupPath": "private/session-operations/history-action.backup"});
            let error = anyhow::Error::new(AppServerClientError::Rpc(cutex::app_server::protocol::RpcError {
                code: -32000, message: "Projection failed after native history changed".into(),
                data: Some(receipt.clone()),
            })).context("Claude structural operation failed");
            let result = failure("history_revert_failed", error);
            assert_eq!(result.details, receipt);
            assert_eq!(result.outcome_unknown, unknown);
            assert!(!result.retryable);
        }
        let result = failure("history_revert_failed",
            anyhow::Error::new(AppServerClientError::Transport("response lost".into())));
        assert!(result.outcome_unknown);
        assert!(!result.retryable);
    }

    #[test]
    fn revert_params_carry_rewind_files_only_when_requested() {
        assert_eq!(revert_params("turn-2", false), json!({"beforeTurnId": "turn-2"}));
        assert_eq!(revert_params("turn-2", true), json!({"beforeTurnId": "turn-2", "rewindFiles": true}));
    }

    #[test]
    fn committed_history_with_failed_restart_returns_a_warning() {
        let (restarted, warnings) = restart_report(&json!({"state": "failed", "restartError": "ProviderError"}));
        assert!(!restarted);
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0]["code"], "claude_runtime_restart_failed");
        assert!(warnings[0]["message"].as_str().unwrap().contains("do not repeat"));
        assert_eq!(restart_report(&json!({"state": "offline"})), (false, vec![]));
        assert_eq!(restart_report(&json!({"state": "waiting", "connectionId": "new"})), (true, vec![]));
        assert_eq!(restart_report(&json!({"state": "working"})), (false, vec![]));
    }

    fn claude_record(runtime_pid: Option<u32>) -> CutexSessionRecord {
        let mut record = CutexSessionRecord::new_at(
            "cutex.claude".into(), None, "host".into(), "/work".into(),
            Some("claude-profile".into()), "2026-10-10T00:00:00Z".into(),
        )
        .unwrap();
        record.runtime_pid = runtime_pid;
        record.claude_session = Some(cutex::runtime::claude::ClaudeSession {
            deployment: cutex::runtime::claude::ClaudeDeployment {
                python: "/python".into(), adapter_source: "/adapter".into(),
                claude_cli: "/claude".into(), claude_home: "/claude-home".into(),
                tui_binary: "/claude-tui".into(),
            },
            thread_id: "018a0000-0000-7000-8000-000000000001".into(),
            state_dir: "/state".into(),
            model: "sonnet".into(),
            effort: None,
            instructions: String::new(),
            allow_write: false,
            allow_exec: false, write_explicit: false, exec_explicit: false,
            native_session_id: Some("018a0000-0000-7000-8000-0000000000aa".into()),
            connection_id: Some("c1".into()),
            initial_permission_mode: None,
        });
        record
    }

    /// The adapter's `claude/thread/revert` receipt (`session_ops.py` audit
    /// record plus the restored runtime).
    fn revert_receipt(runtime: Value, backup: Value) -> Value {
        json!({"threadId": "018a0000-0000-7000-8000-000000000001", "beforeTurnId": "turn-2",
            "removedTurnIds": ["turn-2", "turn-3"], "sourceSessionId": "018a0000-0000-7000-8000-0000000000aa",
            "backupPath": backup, "rewindFilesRequested": false, "filesRewound": false,
            "historyCommitted": true, "nativeSessionId": "018a0000-0000-7000-8000-0000000000bb",
            "runtime": runtime, "actionId": "action-1", "state": "completed",
            "receiptPath": "/state/session-operations/action-1.json"})
    }

    fn validate(method: &str, result: Value) -> Result<(), String> {
        cutex::management::v2::contract_validation::validate_cutex_response(&json!({
            "contractVersion": 2, "requestId": "r", "cutexSessionId": "cutex.claude",
            "cutex": {"method": method, "result": result},
        }))
    }

    #[test]
    fn revert_responses_match_the_management_contract() {
        const REVERT: &str = cutex::management::v2::history_revert::METHOD;
        let backup = json!("/claude-home/projects/w/018a0000-0000-7000-8000-0000000000aa.jsonl");
        let restarted = revert_response(&claude_record(Some(42)), "turn-2", 8, revert_receipt(
            json!({"threadId": "t", "state": "waiting", "connectionId": "c2", "processId": 43}), backup.clone()));
        assert_eq!(restarted["runtimeRestarted"], true);
        assert_eq!(restarted["removedTurns"], 2);
        validate(REVERT, restarted).expect("restarted runtime");
        let failed = revert_response(&claude_record(Some(42)), "turn-2", 7, revert_receipt(
            json!({"threadId": "t", "state": "failed", "sessionId": "s", "restartError": "ProviderError"}), backup));
        assert_eq!(failed["warnings"][0]["code"], "claude_runtime_restart_failed");
        validate(REVERT, failed).expect("committed history, restart failed");
        // Offline, first turn reverted, no native transcript existed.
        let offline = revert_response(&claude_record(None), "turn-2", 7, revert_receipt(
            json!({"threadId": "t", "state": "offline", "processId": null}), Value::Null));
        assert_eq!(offline["live"], false);
        validate(REVERT, offline).expect("offline runtime without a transcript");
    }

    #[test]
    fn fork_warnings_reach_the_management_response() {
        use cutex::management::v2::session_fork::{fork_result, METHOD};
        let facts = json!({"threadId": "018a0000-0000-7000-8000-000000000002",
            "forkedThroughTurnId": "turn-1", "sourceThreadId": "018a0000-0000-7000-8000-000000000001",
            "sourceRuntime": {"threadId": "t", "state": "failed", "restartError": "ProviderError"}});
        let facts = fork_facts(&claude_record(Some(42)), "cutex.fork", "018a0000-0000-7000-8000-000000000002",
            "Claude (fork)", &facts);
        let result = fork_result("cutex.claude", &facts, json!({"cutexSessionId": "cutex.fork"}));
        assert_eq!(result["warnings"][0]["code"], "claude_runtime_restart_failed");
        validate(METHOD, result).expect("fork with a source restart warning");
        let facts = fork_facts(&claude_record(None), "cutex.fork", "018a0000-0000-7000-8000-000000000002",
            "Claude (fork)", &json!({"forkedThroughTurnId": null, "sourceRuntime": {"state": "offline"}}));
        let result = fork_result("cutex.claude", &facts, json!({}));
        assert_eq!(result["warnings"], json!([]));
        validate(METHOD, result).expect("offline fork");
    }
}

fn refresh_observer(source: &CutexSessionRecord, runtime: &Value) -> anyhow::Result<()> {
    if source.runtime_pid.is_some() && runtime["connectionId"].as_str().is_some() {
        super::claude_runtime::disconnect_observer(&source.cutex_session_id)?;
        super::claude_runtime::observe(&source.cutex_session_id)
            .context("history operation committed; reconnecting the management observer failed")?;
    }
    Ok(())
}

/// Imports a just-created Claude record (`create_profile`, managed) into the
/// Agent Management roster under `name` (action id `<action>:<id>`).
pub(super) fn import_claude_agent(
    principal: &HumanManagementPrincipal,
    id: &str,
    name: &str,
    action: &str,
) -> anyhow::Result<()> {
    use cutex::agent_management::{AgentActionId, DurableImportRequest};
    let path = cutex::session::store::cutex_sessions_path()?;
    let provider = super::management_context::management_agent_provider()?;
    let candidate = provider
        .durable_agent_candidates(principal, &path)?
        .into_iter()
        .find(|c| {
            c.cutex_session_id
                .as_ref()
                .is_some_and(|v| v.as_str() == id)
        })
        .context("import candidate missing")?;
    let receipt = provider.import_durable_agent(
        principal,
        &path,
        &DurableImportRequest {
            action_id: AgentActionId::new(format!("{action}:{id}"))?,
            candidate,
            confirmed_formal_name: name.into(),
            assignment: None,
            detach: None,
        },
    )?;
    ensure!(
        receipt.complete,
        "import incomplete: {}",
        receipt.error.unwrap_or_default()
    );
    Ok(())
}

pub(super) fn import_and_assign(
    principal: &HumanManagementPrincipal,
    source: &CutexSessionRecord,
    id: &str,
    name: &str,
) -> anyhow::Result<()> {
    use cutex::agent_management::AgentActionId;
    use cutex::management::control_plane::{
        HumanManagementProjectMutationKind, HumanManagementProjectMutationRequest,
        HumanManagementProjectMutationSchema,
    };
    let provider = super::management_context::management_agent_provider()?;
    let child=cutex::role_revision::CutexSessionId::new(id)
        .map_err(|_| anyhow::anyhow!("invalid fork session ID"))?;
    if let Some(entry)=provider.store().snapshot()?.agents.get(&child) {
        ensure!(entry.retired_at.is_none() && entry.spec.name==name,"fork roster entry has changed");
    } else {
        import_claude_agent(principal, id, name, "claude-fork-import")?;
    }
    let snapshot = provider.store().snapshot()?;
    let source_id = cutex::role_revision::CutexSessionId::new(source.cutex_session_id.clone())
        .map_err(|_| anyhow::anyhow!("invalid source session ID"))?;
    let project = snapshot
        .agents
        .get(&source_id)
        .and_then(|agent| cutex::agent_management::current_project_id(&snapshot, agent));
    if let Some(project) = project {
        if let Some(existing)=snapshot.agents.get(&child)
            .and_then(|agent|cutex::agent_management::current_project_id(&snapshot,agent)) {
            ensure!(existing==project,"fork belongs to another project");
            return Ok(());
        }
        let summary = super::management_context::list_management_projects(principal)?
            .projects
            .into_iter()
            .find(|p| p.project_id == project)
            .context("source project disappeared")?;
        super::management_context::execute_management_project_mutation(
            principal,
            &HumanManagementProjectMutationRequest {
                schema: HumanManagementProjectMutationSchema::V1,
                action_id: AgentActionId::new(format!("claude-fork-member:{id}"))?,
                project_id: summary.project_id,
                expected_authority_epoch: Some(summary.authority_epoch),
                expected_project_revision: Some(summary.project_revision),
                operation: HumanManagementProjectMutationKind::AddMember {
                    cutex_session_id: cutex::role_revision::CutexSessionId::new(id)
                        .map_err(|_| anyhow::anyhow!("invalid fork session ID"))?,
                },
            },
        )?;
    }
    Ok(())
}

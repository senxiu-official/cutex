//! Structural adapter operations never submit a model prompt. An offline
//! operation owns a temporary adapter only; a live adapter keeps its endpoint.
use super::*;

pub const TEMPORARY_OWNER_FILE: &str = "temporary-structural-adapter.json";

fn uncertain_request(error: &crate::app_server::client::AppServerClientError) -> bool {
    use crate::app_server::client::AppServerClientError;
    match error {
        AppServerClientError::Timeout { .. } | AppServerClientError::Disconnected(_)
            | AppServerClientError::Transport(_) => true,
        AppServerClientError::Rpc(error) => error.data.as_ref()
            .and_then(|data| data.get("outcomeUnknown")).and_then(Value::as_bool) == Some(true),
        _ => false,
    }
}

fn temporary_owner(id: &str, session: &ClaudeSession, ready: &Ready, method: &str) -> Value {
    json!({"version": 1, "cutexSessionId": id, "threadId": session.thread_id,
        "operationId": uuid::Uuid::new_v4().to_string(), "method": method,
        "adapterPid": ready.pid, "runtimeId": ready.runtime_id,
        "processStartedAt": crate::platform::process::process_started_at(ready.pid).ok().map(|at| at.to_rfc3339()),
        "recordedAt": Utc::now().to_rfc3339(), "state": "preparing",
        "recovery": "Inspect session-operations and the saved native binding before retrying; a retained adapter may still finish the operation."})
}

fn save_temporary_owner(session: &ClaudeSession, owner: &Value) -> anyhow::Result<()> {
    write_private_pretty_json_atomic(&session.state_dir.join(TEMPORARY_OWNER_FILE), owner, "temporary Claude structural adapter")
}

fn finish_temporary_owner(session: &ClaudeSession, owner: &mut Value, state: &str) {
    owner["state"] = json!(state);
    owner["updatedAt"] = json!(Utc::now().to_rfc3339());
    if let Err(error) = save_temporary_owner(session, owner) {
        eprintln!("Unable to update temporary Claude adapter owner at {}: {error:#}", session.state_dir.join(TEMPORARY_OWNER_FILE).display());
    }
}

/// Directory under the cutex home with the user-level skills every Claude
/// agent of this host sees (all Claude accounts share it). cutex manages it;
/// Claude Code's own `~/.claude/skills` is never read.
pub const USER_SKILLS_DIR: &str = "claude-skills";

/// `~/.cutex/claude-skills` (it may not exist).
pub fn user_skills_root() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::config_dir()?.join(USER_SKILLS_DIR))
}

/// Only project skills, a dedicated per-account managed catalog and the
/// cutex-managed user-level directory are opened. The general Claude
/// home/settings/plugin discovery remains disabled.
pub fn managed_skill_roots(record: &CutexSessionRecord) -> anyhow::Result<Vec<PathBuf>> {
    managed_skill_roots_with(record, Some(&user_skills_root()?))
}

pub(crate) fn managed_skill_roots_with(record: &CutexSessionRecord, user: Option<&Path>) -> anyhow::Result<Vec<PathBuf>> {
    let session = record
        .claude_session
        .as_ref()
        .context("Claude session missing")?;
    let workspace = Path::new(&record.cwd).canonicalize()?;
    let account = session.deployment.claude_home.canonicalize()?;
    // The user-level root contains itself (a link to elsewhere is followed
    // once, then every skill must stay inside its target).
    let user = user.filter(|path| path.is_dir()).map(Path::canonicalize).transpose()?;
    let mut candidates = vec![
        (workspace.clone(), workspace.join(".agents/skills")),
        (workspace.clone(), workspace.join(".claude/skills")),
        (account.clone(), account.join("cutex-skills")),
    ];
    if let Some(user) = user {
        candidates.push((user.clone(), user));
    }
    let mut roots = Vec::new();
    for (base, path) in candidates {
        if path.is_dir() {
            let resolved = path.canonicalize()?;
            if !resolved.starts_with(&base) {
                eprintln!("Skipping managed skill root outside its workspace/account: {}", path.display());
                continue;
            }
            // Canonical paths are used for containment, but Python and clients
            // exchange ordinary Windows paths rather than Win32 verbatim ones.
            let public = PathBuf::from(crate::agent_management::strip_verbatim_prefix(
                resolved.to_str().context("managed skill root is not valid Unicode")?,
            ));
            if !roots.contains(&public) {
                roots.push(public);
            }
        }
    }
    Ok(roots)
}

pub fn request(id: &str, method: &str, params: Value) -> anyhow::Result<Value> {
    request_before_mutation(id, method, params, |_| Ok(()))
}

/// Read a bounded SQLite snapshot of the stopped adapter's projection into
/// the private directory of a temporary account verification adapter.
pub(super) fn snapshot_adapter_database(source: &Path, destination: &Path) -> anyhow::Result<()> {
    let source = rusqlite::Connection::open_with_flags(
        source.join("state.sqlite3"), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let mut target = rusqlite::Connection::open(destination.join("state.sqlite3"))?;
    rusqlite::backup::Backup::new(&source, &mut target)?.run_to_completion(64, Duration::from_millis(5), None)?;
    Ok(())
}

/// Allow a transcript-less transfer only with positive proof that this
/// UUID is reserved but has never carried a turn.
pub(super) fn unused_native_session(session: &ClaudeSession, native_id: &str) -> anyhow::Result<bool> {
    let database = rusqlite::Connection::open_with_flags(
        session.state_dir.join("state.sqlite3"), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    Ok(database.query_row(
        "SELECT attempted=0 AND NOT EXISTS(SELECT 1 FROM turns WHERE thread_id=?1)
         FROM sdk_sessions WHERE thread_id=?1 AND session_id=?2",
        rusqlite::params![session.thread_id, native_id], |row| row.get(0),
    )?)
}

pub fn request_before_mutation(
    id: &str,
    method: &str,
    mut params: Value,
    before_mutation: impl FnOnce(u32) -> anyhow::Result<()>,
) -> anyhow::Result<Value> {
    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    let lane = crate::management::v2::user_input::session_input_lock(id)?;
    let _operation = lane.reserve()?;
    ensure!(
        matches!(method, "claude/thread/fork" | "claude/thread/revert"),
        "unsupported structural operation"
    );
    let initial = record(id)?;
    let _guard = lock(
        initial
            .claude_session
            .as_ref()
            .context("Claude session missing")?,
    )?;
    let record = record(id)?;
    ensure!(!crate::agent_management::agent_execution_blocked(&record), "restore the archived agent first");
    ensure!(
        crate::runtime::lifecycle::cutex_session_host_is_local(
            &record.host_id,
            &crate::platform::host::current_host_name()
        ),
        "use the session's own host"
    );
    let session = record
        .claude_session
        .as_ref()
        .context("Claude session missing")?;
    let feature = if method == "claude/thread/revert" {
        "historyRevert"
    } else {
        "fork"
    };
    ensure!(
        adapter_features(&session.deployment.adapter_source)[feature] == true,
        "this adapter does not support {feature}; install and repin to claude-r8"
    );
    if params["rewindFiles"] == true {
        ensure!(
            adapter_features(&session.deployment.adapter_source)["fileRewind"] == true,
            "this adapter does not support fileRewind; install and repin to claude-r8"
        );
    }
    params["threadId"] = json!(session.thread_id);
    let temporary = connect(session).is_err();
    let (client, ready) = ensure_server_for_operation(&record, method=="claude/thread/revert" && params["rewindFiles"]==true)?;
    let mut owner = temporary.then(|| temporary_owner(id, session, &ready, method));
    if let Some(owner) = &owner {
        if let Err(error) = save_temporary_owner(session, owner) {
            // No structural request has been sent; shutting down our fresh
            // server is safe if its ownership receipt could not be persisted.
            let _ = client.handle().request("claude/server/shutdown", json!({"runtimeId": ready.runtime_id}));
            return Err(error);
        }
    }
    let mut mutation_sent = false;
    let result = (|| -> anyhow::Result<Value> {
        client.handle().request(
            "claude/thread/ensure",
            json!({"threadId": session.thread_id,
            "cwd": record.cwd, "model": session.model, "instructions": session.instructions}),
        )?;
        if let Some(expected) = &session.native_session_id {
            let saved = client.handle().request(
                "claude/thread/inspect",
                json!({"threadId": session.thread_id}),
            )?;
            ensure!(saved["nativeSession"]["session_id"].as_str() == Some(expected),
                "Claude native history mapping changed; inspect the saved adapter state");
        }
        if let Some(owner) = &mut owner {
            owner["state"] = json!("request_pending");
            save_temporary_owner(session, owner)?;
        }
        let mut window=None;
        let mut skipped=false;
        if method=="claude/thread/revert" && params["rewindFiles"]==true {
            let guarded=client.initialize_response()["memoryRewindGuardV1"]==true;
            let preflight=(||->anyhow::Result<Value>{
                let directory=crate::memory::load_agent_management_directory()?;
                let Some(scope)=crate::memory::memory_scope_for_session(&directory,id)? else{return Ok(Value::Null)};
                ensure!(guarded,"memory_rewind_overlap");
                let facts=client.handle().request("claude/thread/memoryRewindPreview",
                    json!({"threadId":session.thread_id,"beforeTurnId":params["beforeTurnId"],"directory":scope.dir}))?;
                if facts["status"]=="clear" {
                    return Ok(json!({"directory":scope.dir,"protection":"clear","actionId":uuid::Uuid::new_v4().simple().to_string()}))
                }
                ensure!(matches!(facts["status"].as_str(),Some("overlap"|"unknown")),"memory_rewind_unavailable");
                for path in facts["paths"].as_array().context("memory_rewind_unavailable")? {
                    let path=std::path::Path::new(path.as_str().context("memory_rewind_unavailable")?);
                    ensure!((path.parent()==Some(scope.dir.as_path()) || path.components().count()==1) && path.file_name().and_then(|n|n.to_str())
                        .is_some_and(|n|matches!(crate::memory::MemoryFileName::parse(n),Ok(crate::memory::MemoryFileName::Entry(_)))),"memory_rewind_unavailable");
                }
                let snapshot=crate::memory::store::history::rewind::Window::start_for_process(id,&scope.dir, ready.pid)?;
                let authorization=json!({"directory":scope.dir,"protection":"snapshot","actionId":snapshot.action});
                window=Some(snapshot);
                Ok(authorization)
            })();
            match preflight {
                Ok(value) if guarded=>params["cutexMemoryRewindV1"]=value,
                Ok(_)=>{},
                Err(_)=>{
                    params.as_object_mut().context("invalid revert parameters")?.remove("rewindFiles");
                    skipped=true;
                }
            }
        }
        if let Err(error)=before_mutation(ready.pid){
            if let Some(snapshot)=window.as_ref(){let _=snapshot.cancel();}
            return Err(error)
        }
        mutation_sent = true;
        let timeout = structural_timeout(method, &session.state_dir);
        let mut outcome=client.handle().request_with_timeout(method, params, timeout);
        if let Some(snapshot)=window {
            match &mut outcome {
                Ok(value)=>{
                    let proof=value.as_object_mut().and_then(|o|o.remove("memoryRewindAfter")).unwrap_or(Value::Null);
                    value["memoryProtection"]=snapshot.finish(&proof)
                        .unwrap_or_else(|_|json!({"status":"pending","actionId":snapshot.action,"externalWritesGuaranteed":false}));
                },
                Err(crate::app_server::client::AppServerClientError::Rpc(rpc))=>{
                    if rpc.data.as_ref().is_some_and(|v|v["outcomeUnknown"]==true) {
                        // No proof of SDK completion. Keep the durable fence.
                    } else if let Some(proof)=rpc.data.as_mut().and_then(Value::as_object_mut).and_then(|o|o.remove("memoryRewindAfter")){
                        let _=snapshot.finish(&proof);
                    }else if rpc.code == -32009 && rpc.data.as_ref().is_some_and(|v|v["outcomeUnknown"]==false){
                        let _=snapshot.cancel();
                    }
                }
                Err(_)=>{} // Transport loss retains the window and the owner's references.
            }
        }
        let mut result=outcome?;
        if skipped {result["rewindFilesBlockedReason"]=json!("memory_rewind_unavailable");}
        Ok(result)
    })();
    if let Some(owner) = &mut owner {
        let uncertain = mutation_sent && result.as_ref().err()
            .and_then(|error| error.downcast_ref::<crate::app_server::client::AppServerClientError>())
            .is_some_and(uncertain_request);
        if uncertain {
            finish_temporary_owner(session, owner, "outcome_unknown");
            eprintln!("Claude structural operation outcome is unknown; retained adapter PID {} (runtime {}). Ownership and recovery details: {}",
                ready.pid, ready.runtime_id, session.state_dir.join(TEMPORARY_OWNER_FILE).display());
        } else {
            if let Ok(result) = &result {
                owner["actionId"] = result["actionId"].clone();
                owner["receiptPath"] = result["receiptPath"].clone();
            }
            let shutdown = client.handle().request("claude/server/shutdown", json!({"runtimeId": ready.runtime_id}));
            finish_temporary_owner(session, owner, if shutdown.is_ok() { "shutdown_requested" } else { "shutdown_unconfirmed" });
            if let Err(error) = shutdown {
                eprintln!("Temporary Claude adapter PID {} shutdown is unconfirmed ({error}); ownership recorded at {}",
                    ready.pid, session.state_dir.join(TEMPORARY_OWNER_FILE).display());
            }
        }
    }
    let result = result.with_context(|| if temporary {
        format!("Claude structural adapter PID {} is tracked at {}", ready.pid, session.state_dir.join(TEMPORARY_OWNER_FILE).display())
    } else { "Claude structural operation failed".into() })?;
    let runtime = if method == "claude/thread/revert" {
        &result["runtime"]
    } else {
        &result["sourceRuntime"]
    };
    let native = if method == "claude/thread/revert" {
        Some(
            result["nativeSessionId"]
                .as_str()
                .context("revert omitted native session identity")?,
        )
    } else {
        session.native_session_id.as_deref()
    };
    let connection = runtime["connectionId"].as_str();
    if method == "claude/thread/revert" || connection.is_some() {
        crate::session::store::update_session_row(&cutex_sessions_path()?, id, |current| {
            apply_binding(current, session, native, connection)
        })?
        .context("session removed during revert; inspect the recovery receipt")?;
        if connection.is_some() && !temporary {
            let current = super::record(id)?;
            client.handle().request(
                "claude/externalInput/bind",
                super::external_bind_params(id,&current)?,
            )?;
            refresh_mcp_binding(id)?;
        }
    }
    Ok(result)
}

fn apply_binding(
    current: &mut CutexSessionRecord,
    expected: &ClaudeSession,
    native: Option<&str>,
    connection: Option<&str>,
) -> anyhow::Result<()> {
    ensure!(
        current.claude_session.as_ref() == Some(expected),
        "Claude binding changed during history operation; inspect the recovery receipt"
    );
    // Compute every fallible value before mutating the in-memory row.
    let generation = if connection.is_some() && expected.connection_id.as_deref() != connection {
        current
            .runtime_generation
            .checked_add(1)
            .context("generation overflow")?
    } else {
        current.runtime_generation
    };
    let binding = current.claude_session.as_mut().unwrap();
    binding.native_session_id = native.map(str::to_owned);
    if let Some(connection) = connection {
        binding.connection_id = Some(connection.into());
        current.current_runtime_agent_id = Some(format!("claude.{connection}"));
    }
    current.runtime_generation = generation;
    current.updated_at = Utc::now().to_rfc3339();
    Ok(())
}

/// Verify both sides of an adapter fork without opening any message or
/// instruction columns. The target projection is authoritative for defaults
/// that may have changed in the source after the fork.
pub fn verified_fork_settings(
    session: &ClaudeSession,
    action: &str,
    target: &Path,
    thread: &str,
    native: &str,
    cwd: &str,
    through: Option<&str>,
) -> anyhow::Result<(String, Option<String>)> {
    use rusqlite::{Connection, OpenFlags, OptionalExtension};
    let read = |dir: &Path| -> anyhow::Result<Connection> {
        let file = dir.join("state.sqlite3");
        ensure!(
            file.is_file() && !file.is_symlink() && !dir.is_symlink(),
            "invalid fork database"
        );
        let conn = Connection::open_with_flags(file, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.pragma_update(None, "trusted_schema", false)?;
        Ok(conn)
    };
    let source = read(&session.state_dir)?;
    let confirmed: bool = source.query_row(
        "SELECT EXISTS(SELECT 1 FROM session_operations WHERE id=?1 AND thread_id=?2
         AND kind='fork' AND state='completed' AND json_extract(data,'$.threadId')=?3
         AND json_extract(data,'$.nativeSessionId')=?4 AND json_extract(data,'$.stateDir')=?5
         AND json_extract(data,'$.forkedThroughTurnId') IS ?6
         AND json_extract(data,'$.sourceThreadId')=?2 AND json_extract(data,'$.cwd')=?7)",
        rusqlite::params![
            action,
            session.thread_id,
            thread,
            native,
            target.to_str().context("invalid fork path")?,
            through,
            cwd
        ],
        |r| r.get(0),
    )?;
    ensure!(confirmed, "Claude operation journal does not confirm this fork");
    let target = read(target)?;
    let model: String = target.query_row(
        "SELECT t.model FROM threads t WHERE t.id=?1 AND t.cwd=?2
         AND EXISTS (SELECT 1 FROM sdk_sessions s WHERE s.thread_id=t.id AND s.session_id=?3)
         AND EXISTS (SELECT 1 FROM thread_properties p WHERE p.thread_id=t.id
            AND json_extract(p.data,'$.forkedFromId')=?4)",
        rusqlite::params![thread, cwd, native, session.thread_id],
        |r| r.get(0),
    )?;
    let has = |table: &str| {
        target.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
            [table],
            |r| r.get::<_, bool>(0),
        )
    };
    let model = if has("thread_launch_models")? {
        target
            .query_row(
                "SELECT model FROM thread_launch_models WHERE thread_id=?1",
                [thread],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(model)
    } else {
        model
    };
    let effort = if has("thread_efforts")? {
        target
            .query_row(
                "SELECT effort FROM thread_efforts WHERE thread_id=?1",
                [thread],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten()
    } else {
        None
    };
    ensure!(!model.is_empty(), "fork has no model");
    Ok((model, effort))
}

fn structural_timeout(method: &str, state_dir: &Path) -> Duration {
    if method != "claude/thread/fork" {
        return Duration::from_secs(120);
    }
    // Large projections spend most of their time copying the adapter database.
    // Allow one extra second per MiB, including uncheckpointed pages.
    let bytes = ["state.sqlite3", "state.sqlite3-wal"]
        .into_iter()
        .filter_map(|file| std::fs::metadata(state_dir.join(file)).ok())
        .fold(0u64, |n, file| n.saturating_add(file.len()));
    Duration::from_secs(120 + (bytes / (1024 * 1024)).min(1680))
}

/// Construct a new, offline agent without inheriting any runtime ownership,
/// queued work, launch claims, or pending deployment changes from the source.
pub fn fork_record(
    source: &CutexSessionRecord,
    id: &str,
    name: &str,
    facts: &Value,
) -> anyhow::Result<CutexSessionRecord> {
    fork_record_with_creator(source, id, name, facts, None)
}

pub fn fork_record_with_creator(
    source: &CutexSessionRecord,
    id: &str,
    name: &str,
    facts: &Value,
    creator: Option<crate::session::model::SessionCreatedBy>,
) -> anyhow::Result<CutexSessionRecord> {
    let source_session = source
        .claude_session
        .as_ref()
        .context("Claude source missing")?;
    let thread = facts["threadId"]
        .as_str()
        .context("fork omitted threadId")?;
    let native = facts["nativeSessionId"]
        .as_str()
        .context("fork omitted nativeSessionId")?;
    ensure!(
        uuid::Uuid::parse_str(thread).is_ok() && uuid::Uuid::parse_str(native).is_ok(),
        "invalid fork identities"
    );
    ensure!(
        thread != source_session.thread_id
            && Some(native) != source_session.native_session_id.as_deref(),
        "fork reused source identity"
    );
    let target = crate::config::paths::runtime_dir()?
        .join("claude/sessions")
        .join(id);
    ensure!(
        Path::new(
            facts["stateDir"]
                .as_str()
                .context("fork omitted stateDir")?
        ) == target,
        "fork state directory differs from its allocated destination"
    );
    ensure!(
        target.join("state.sqlite3").is_file(),
        "fork projection was not persisted"
    );
    let mut record = CutexSessionRecord::new(
        id.into(),
        None,
        source.host_id.clone(),
        source.cwd.clone(),
        source.profile.clone(),
    )?;
    record.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
    record.agent_enabled = source.agent_enabled;
    record.registration_class = source.registration_class;
    record.agent_groups = source.agent_groups.clone();
    record.formal_agent_name = source.formal_agent_name.as_ref().map(|_| name.into());
    record.thread_name = Some(name.into());
    record.display_name_hint = Some(name.into());
    record.exposed_to_backend = true;
    record.model_defaults = source.model_defaults.clone();
    record.reasoning_defaults = source.reasoning_defaults.clone();
    record.permission_defaults = source.permission_defaults.clone();
    record.approval_policy = source.approval_policy.clone();
    record.sandbox_mode = source.sandbox_mode.clone();
    record.sandbox_network_access = source.sandbox_network_access;
    record.sandbox_writable_roots = source.sandbox_writable_roots.clone();
    let mut binding = source_session.clone();
    binding.thread_id = thread.into();
    binding.native_session_id = Some(native.into());
    binding.connection_id = None;
    binding.state_dir = target;
    record.claude_session = Some(binding);
    crate::session::fork::inherit_fork_preferences(source, &mut record);
    record.stamp_created_by_at_creation(creator.as_ref())?;
    Ok(record)
}

#[cfg(test)]
#[path = "structure_tests.rs"]
mod tests;

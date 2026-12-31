//! `ManagementRequestContext::fork_session`: fork an agent as a NEW agent
//! (Management `cutex/session/fork`).
//!
//! The fork is made from storage on a private short-lived native app-server
//! on the source session's native home (the same reader offline history
//! uses), so the source runtime, online or not, is never touched:
//!
//! 1. resolve the boundary: `afterTurnId` must be a completed turn of the
//!    source thread (`turn_not_found` / `turn_in_progress`); without it the
//!    newest completed turn (a running turn is left out). The private native
//!    has not loaded the source thread, so it lists a turn the live runtime
//!    is still running as `interrupted`: the runtime's active turn is taken
//!    from the runtime manager instead;
//! 2. native `thread/fork {threadId, lastTurnId}` (inclusive; `beforeTurnId`
//!    only when the sole turn is still running), `excludeTurns: true`. The
//!    boundary is always pinned: the private native reads storage after the
//!    listing, and a busy source may have appended a turn meanwhile. Native
//!    refuses a boundary turn storage still has running (a runtime this
//!    process does not manage, or one that stopped mid-turn); without
//!    `afterTurnId` that turn is then left out too;
//! 3. verify the forked thread was persisted, close the private native
//!    (graceful: stdin closed, it flushes and exits);
//! 4. adopt the forked thread like a newly created one: agent (durable
//!    import) or quick chat (`session_only`) like the source, with the
//!    source's profile, model, reasoning and launch permissions, then make it
//!    visible, name it and add it to the source's project. Its history is
//!    taken from the home it was forked in (the source's native home, not the
//!    selected deployment's), the inherited source history only up to the
//!    byte prefix the fork references, so a live source may keep writing;
//! 5. when adoption gave the fork a home of its own, delete the copy native
//!    left in the source's home: it is no session's history, but it kept the
//!    source's rollouts referenced, so deleting the source was refused.
use cutex::platform::lock_accounting::checked_operation;
use cutex::catalog::{CatalogEndpoint, CatalogError};
use cutex::management::control_plane::HumanManagementPrincipal;
use cutex::management::v2::managed_worktrees::{self, WorktreeReservation};
use cutex::management::v2::session_fork::{default_fork_name, SessionForkRequest};
use cutex::management::v2::session_coordination::{OperationLane, OperationReservation};
use cutex::management::v2::user_input::UserInputExecutionError;
use cutex::session::model::CutexSessionRecord;
use serde_json::{json, Value};

fn error(code: &str, message: impl Into<String>, retryable: bool, details: Value) -> UserInputExecutionError {
    UserInputExecutionError {
        stage: "route".into(),
        code: code.into(),
        message: message.into(),
        retryable,
        details,
        outcome_unknown: false,
    }
}

fn failed(step: &str, error_text: impl std::fmt::Display, details: Value) -> UserInputExecutionError {
    error(
        "session_fork_failed",
        format!("session fork failed while {step}: {error_text:#}"),
        false,
        details,
    )
}

/// Natives up to r52.1 refuse to fork a thread with an unfinished
/// ExternalInput obligation: a retryable conflict naming what blocks it.
fn fork_blocked_by_external_input(cutex_session_id: &str) -> UserInputExecutionError {
    let details = cutex::app_server::external_recovery::fork_blocked_details(cutex_session_id);
    let message = if details["blockedBy"] == "held" {
        "a message to this agent is held; retry it from the agent's messages, then fork"
    } else {
        "the agent is still working on a message; fork after it finished"
    };
    error("session_fork_blocked_external_input", message, details["blockedBy"] != "held", details)
}

fn unsupported(message: &str) -> UserInputExecutionError {
    error("session_fork_unsupported", message, false, json!({}))
}

/// One turn of the source thread, newest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TurnSummary {
    pub id: String,
    pub in_progress: bool,
}

/// What native `thread/fork` gets and which turn the fork ends with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ForkBoundary {
    pub last_turn_id: Option<String>,
    pub before_turn_id: Option<String>,
    pub through_turn_id: Option<String>,
}

/// Boundary for `after_turn_id` (`None`: newest completed turn) over the
/// source's turns, newest first.
pub(crate) fn fork_boundary(
    turns: &[TurnSummary],
    after_turn_id: Option<&str>,
) -> Result<ForkBoundary, UserInputExecutionError> {
    match after_turn_id {
        Some(turn) => {
            let found = turns.iter().find(|candidate| candidate.id == turn).ok_or_else(|| {
                error(
                    "turn_not_found",
                    format!("turn {turn} is not in this thread's history"),
                    false,
                    json!({ "turnId": turn }),
                )
            })?;
            if found.in_progress {
                return Err(error(
                    "turn_in_progress",
                    "the turn is still running; fork after it completed or pick an earlier turn",
                    true,
                    json!({ "turnId": turn }),
                ));
            }
            Ok(ForkBoundary {
                last_turn_id: Some(turn.to_string()),
                before_turn_id: None,
                through_turn_id: Some(turn.to_string()),
            })
        }
        // Pinned even when the newest turn is the boundary: without
        // `lastTurnId` native forks whatever history it reads, which can
        // already hold a turn started after `turns` was listed.
        None => match turns.iter().position(|turn| !turn.in_progress) {
            Some(index) => Ok(ForkBoundary {
                last_turn_id: Some(turns[index].id.clone()),
                before_turn_id: None,
                through_turn_id: Some(turns[index].id.clone()),
            }),
            None => Ok(ForkBoundary {
                last_turn_id: None,
                before_turn_id: turns.last().map(|turn| turn.id.clone()),
                through_turn_id: None,
            }),
        },
    }
}

/// The private native has not loaded the source thread, so it reports a turn
/// the live runtime is still running as `interrupted`: mark the runtime's
/// active turn as running.
pub(crate) fn mark_live_turn(turns: &mut [TurnSummary], live_turn_id: Option<&str>) {
    if let Some(live) = live_turn_id {
        for turn in turns.iter_mut().filter(|turn| turn.id == live) {
            turn.in_progress = true;
        }
    }
}

/// The active turn of the source's live runtime, if this process runs it.
fn live_turn_id(record: &CutexSessionRecord, source_thread: &str) -> Option<String> {
    super::app_server_runtime::runtime_manager()
        .status(&record.cutex_session_id)
        .ok()
        .flatten()
        .filter(|status| status.thread_id == source_thread)
        .and_then(|status| status.active_turn_id)
}

/// Native refuses a `lastTurnId` whose turn has not finished in storage.
fn is_running_turn_refusal(error: &CatalogError) -> bool {
    matches!(error, CatalogError::Rpc { error, .. } if error.message.contains("in-progress turn"))
}

/// Source turns, newest first: all of them when looking for `after_turn_id`
/// (paged), otherwise only the newest page.
fn list_turns(
    endpoint: &mut dyn CatalogEndpoint,
    thread: &str,
    find: Option<&str>,
) -> Result<Vec<TurnSummary>, CatalogError> {
    let mut turns = Vec::new();
    let mut cursor: Option<String> = None;
    let mut seen = std::collections::BTreeSet::new();
    loop {
        let page = endpoint.request(
            "thread/turns/list",
            json!({"threadId": thread, "sortDirection": "desc", "limit": 100, "itemsView": "summary","cursor": cursor}),
        )?;
        for turn in page.get("data").and_then(Value::as_array).into_iter().flatten() {
            if let Some(id) = turn.get("id").and_then(Value::as_str) {
                turns.push(TurnSummary {
                    id: id.to_string(),
                    in_progress: turn.get("status").and_then(Value::as_str) == Some("inProgress"),
                });
            }
        }
        let found = find.is_some_and(|wanted| turns.iter().any(|turn| turn.id == wanted));
        cursor = page.get("nextCursor").and_then(Value::as_str).map(str::to_owned);
        let Some(next) = &cursor else { break };
        if found || find.is_none() && turns.iter().any(|turn| !turn.in_progress) || !seen.insert(next.clone()) {
            break;
        }
    }
    Ok(turns)
}

fn launch_permissions(record: &CutexSessionRecord) -> Option<cutex::config::new_thread::LaunchPermissions> {
    let sandbox = record.sandbox_mode.clone().or_else(|| record.permission_defaults.clone())?;
    Some(cutex::config::new_thread::LaunchPermissions {
        sandbox,
        approval: record.approval_policy.clone()?,
        approvals_reviewer: record.approvals_reviewer.clone(),
        network_access: record.sandbox_network_access.unwrap_or(false),
        writable_roots: record.sandbox_writable_roots.clone(),
    })
}

fn creation_defaults(record: &CutexSessionRecord) -> Option<cutex::agent_management::HumanCreationDefaults> {
    let profile = record.profile.clone().filter(|profile| !profile.trim().is_empty())?;
    let model = record.model_defaults.clone().filter(|model| !model.trim().is_empty())?;
    Some(cutex::agent_management::HumanCreationDefaults {
        profile,
        model,
        reasoning: record.reasoning_defaults.clone(),
        reasoning_resolution: None,
        permissions: launch_permissions(record).filter(|permissions| permissions.validate_shape().is_ok()),
    })
}

fn fork_creation_defaults(
    record: &CutexSessionRecord,
    target: Option<&cutex::profiles::model::StoredAccount>,
) -> anyhow::Result<Option<cutex::agent_management::HumanCreationDefaults>> {
    match target {
        None => Ok(creation_defaults(record)),
        Some(target) => {
            let configuration =
                cutex::launch::stock::local_configuration_with_profile(Some(&target.name))?;
            Ok(Some(target_creation_defaults(
                record,
                &target.name,
                &configuration.model,
                configuration.reasoning.clone(),
            )))
        }
    }
}
fn target_creation_defaults(
    record: &CutexSessionRecord,
    profile: &str,
    model: &str,
    reasoning: Option<String>,
) -> cutex::agent_management::HumanCreationDefaults {
    cutex::agent_management::HumanCreationDefaults {
        profile: profile.into(),
        model: model.into(),
        reasoning,
        reasoning_resolution: None,
        permissions: launch_permissions(record).filter(|p| p.validate_shape().is_ok()),
    }
}

pub(super) fn resolve_fork_overrides(
    request: &SessionForkRequest,
    target: Option<&cutex::profiles::model::StoredAccount>,
    source_profile: Option<&str>,
    default_model: Option<&str>,
    default_effort: Option<&str>,
) -> Result<Option<(String, Option<String>)>, UserInputExecutionError> {
    if request.model.is_none() && request.reasoning_effort.is_none() {
        return Ok(None);
    }
    let unavailable = || error(
        "fork_model_unavailable", "The account model catalog is unavailable", true, json!({}),
    );
    let source_account;
    let account = match target {
        Some(account) => account,
        None => {
            let profile = source_profile.ok_or_else(unavailable)?;
            source_account = cutex::profiles::store::account_by_key(profile)
                .map_err(|_| unavailable())?.ok_or_else(unavailable)?;
            &source_account
        }
    };
    let catalog = cutex::profiles::catalog_api::models_resource(account).map_err(|_| unavailable())?;
    let model = request.model.as_deref().or(default_model).ok_or_else(unavailable)?;
    resolve_catalog_selection(&catalog, request, model, default_model, default_effort).map(Some)
}

fn resolve_catalog_selection(
    catalog: &Value,
    request: &SessionForkRequest,
    model: &str,
    default_model: Option<&str>,
    default_effort: Option<&str>,
) -> Result<(String, Option<String>), UserInputExecutionError> {
    let lookup = |model: &str| {
        let rows = catalog["models"].as_array()?;
        rows.iter().find(|row| row["id"] == model).or_else(|| {
            let mut aliases = rows.iter().filter(|row| row["requestModel"] == model);
            aliases.next().filter(|_| aliases.next().is_none())
        })
    };
    let row = lookup(model).ok_or_else(|| error(
        "fork_model_unavailable", "The selected model is unavailable for the account", false,
        json!({"model":model}),
    ))?;
    let offers = |effort: &str| row["supportedReasoningEfforts"].as_array()
        .is_some_and(|levels| levels.iter().any(|level| level == effort));
    let effort = match request.reasoning_effort.as_deref() {
        Some(effort) if !offers(effort) => return Err(error(
            "fork_reasoning_unavailable", "The selected model does not offer this reasoning effort",
            false, json!({"model":model,"reasoningEffort":effort}),
        )),
        Some(effort) => Some(effort),
        None => default_model.and_then(lookup)
            .filter(|default| default["id"] == row["id"])
            .and(default_effort)
            .filter(|effort| offers(effort))
            .or_else(|| row["defaultReasoningEffort"].as_str().filter(|effort| offers(effort))),
    };
    Ok((
        row["id"].as_str().unwrap_or(model).into(),
        effort.map(str::to_owned),
    ))
}

fn durable_agent(record: &CutexSessionRecord) -> bool {
    record.agent_enabled
        && record.registration_class == cutex::agent_bus::model::AgentRegistrationClass::Persistent
}

struct Forked {
    /// Native home the fork was made in (the source's own home); adoption
    /// takes the new thread's history from here.
    home: std::path::PathBuf,
    thread: String,
    cwd: String,
    through_turn_id: Option<String>,
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
fn fork_native(
    record: &CutexSessionRecord,
    source_thread: &str,
    after_turn_id: Option<&str>,
    mut worktree: Option<&mut WorktreeReservation>,
) -> Result<Forked, UserInputExecutionError> {
    let home = super::session_history::native_home_for(Some(record))
        .map_err(|e| failed("resolving the native home", e, json!({})))?;
    let mut endpoint = super::session_history::isolated_endpoint(Some(record), &home)
        .map_err(|e| failed("starting a private native app-server", e, json!({})))?;
    let mut turns = list_turns(&mut endpoint, source_thread, after_turn_id)
        .map_err(|e| failed("reading the source history", e, json!({})))?;
    // Read after the listing: a turn listed and still running is then known
    // to the runtime; one that finished in between is complete in storage.
    mark_live_turn(&mut turns, live_turn_id(record, source_thread).as_deref());
    let mut boundary = fork_boundary(&turns, after_turn_id)?;
    if let Some(worktree) = &mut worktree {
        managed_worktrees::mark_native_started(worktree)?;
    }
    let mut retries = 0;
    let response = loop {
        let mut params = json!({ "threadId": source_thread, "excludeTurns": true });
        if let Some(worktree) = &worktree {
            params["cwd"] = json!(worktree.cwd());
        }
        if let Some(turn) = &boundary.last_turn_id {
            params["lastTurnId"] = json!(turn);
        }
        if let Some(turn) = &boundary.before_turn_id {
            params["beforeTurnId"] = json!(turn);
        }
        match endpoint.request("thread/fork", params) {
            Ok(response) => break response,
            // Storage still has the boundary turn running: a runtime this
            // process does not manage, or one that stopped mid-turn. Without
            // `afterTurnId` leave it out like a listed running turn.
            Err(e) if after_turn_id.is_none() && retries < 2 && is_running_turn_refusal(&e) => {
                retries += 1;
                mark_live_turn(&mut turns, boundary.last_turn_id.as_deref());
                boundary = fork_boundary(&turns, None)?;
            }
            Err(e) => {
                return Err(match &e {
                    _ if is_running_turn_refusal(&e) => error(
                        "turn_in_progress",
                        "the turn has not completed (still running, or stopped mid-turn); fork after it completed or pick an earlier turn",
                        true,
                        json!({ "turnId": boundary.last_turn_id }),
                    ),
                    CatalogError::Rpc { error: rpc, .. }
                        if cutex::app_server::external_recovery::is_fork_blocked_by_external_input(&rpc.message) =>
                    {
                        fork_blocked_by_external_input(&record.cutex_session_id)
                    }
                    CatalogError::Rpc { error: rpc, .. } if rpc.code == -32600 => error(
                        "session_fork_unsupported",
                        format!("native thread/fork refused: {}", rpc.message),
                        false,
                        json!({}),
                    ),
                    _ => failed("forking the native thread", e, json!({})),
                })
            }
        }
    };
    let thread = response
        .pointer("/thread/id")
        .and_then(Value::as_str)
        .filter(|id| uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == *id))
        .filter(|id| *id != source_thread)
        .ok_or_else(|| failed("forking the native thread", "native returned no new thread id", json!({})))?
        .to_string();
    let read = endpoint
        .request("thread/read", json!({ "threadId": thread, "includeTurns": false }))
        .map_err(|e| failed("verifying the forked thread", e, json!({ "threadId": thread })))?;
    if read.pointer("/thread/id").and_then(Value::as_str) != Some(thread.as_str())
        || read.pointer("/thread/path").and_then(Value::as_str).is_none()
    {
        return Err(failed("verifying the forked thread", "the forked thread was not persisted", json!({ "threadId": thread })));
    }
    let cwd = response
        .get("cwd")
        .and_then(Value::as_str)
        .or_else(|| read.pointer("/thread/cwd").and_then(Value::as_str))
        .map(cutex::agent_management::strip_verbatim_prefix)
        .map(|cwd| cwd.to_string())
        .unwrap_or_else(|| record.cwd.clone());
    if let Some(worktree) = &worktree {
        let stored_cwd = read.pointer("/thread/cwd").and_then(Value::as_str);
        let matches = worktree.cwd().canonicalize().is_ok_and(|expected| {
            stored_cwd.and_then(|path| std::path::Path::new(path).canonicalize().ok()).as_ref() == Some(&expected)
                && std::path::Path::new(&cwd).canonicalize().ok().as_ref() == Some(&expected)
        });
        if !matches {
            return Err(failed("verifying the forked thread", "native did not persist the requested worktree cwd",
                json!({ "threadId": thread })));
        }
    }
    // Graceful shutdown: closing stdin lets the native flush the new rollout.
    drop(endpoint);
    Ok(Forked { home, thread, cwd, through_turn_id: boundary.through_turn_id })
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn fork_native(_: &CutexSessionRecord, _: &str, _: Option<&str>, _: Option<&mut WorktreeReservation>) -> Result<Forked, UserInputExecutionError> {
    Err(unsupported("session fork requires a local Linux or Windows runtime"))
}

fn current_snapshot(id: &str) -> Result<(u64, bool, u64), String> {
    let store = cutex::session::store::load_cutex_session_store().map_err(|e| format!("{e:#}"))?;
    store
        .sessions
        .get(id)
        .map(|record| (record.durable_revision(), record.exposed_to_backend, record.runtime_generation))
        .ok_or_else(|| "forked session disappeared".to_string())
}

/// Plain desired-state follow-up writes; retried on a racing whole-store CAS.
fn follow_up(id: &str, method: &str, extra: Value) -> Result<(), String> {
    let mut attempt = 0;
    loop {
        let (revision, exposed, _) = current_snapshot(id)?;
        if method == "cutex/session/visibility/show" && exposed {
            return Ok(());
        }
        let mut params = json!({ "expectedRevision": revision });
        if let (Some(params), Some(extra)) = (params.as_object_mut(), extra.as_object()) {
            params.extend(extra.clone());
        }
        match super::management_context::mutate_management_v2_session(id, method, params) {
            Ok(_) => return Ok(()),
            Err(error)
                if attempt < 4
                    && (error.code == "revision_conflict"
                        || error.message.contains("store revision conflict")) =>
            {
                attempt += 1;
                checked_operation!(RetrySleep, std::thread::sleep(std::time::Duration::from_millis(50 * attempt)));
            }
            Err(error) => return Err(error.message),
        }
    }
}

pub(crate) fn fork_for_management(
    principal: &HumanManagementPrincipal,
    cutex_session_id: &str,
    request: &SessionForkRequest,
) -> Result<Value, UserInputExecutionError> {
    let _runtime_reference = cutex::runtime::reference_guard::acquire_shared().map_err(|e| failed("runtime reference fence", e, json!({})))?;
    let lane = cutex::management::v2::user_input::session_input_lock(cutex_session_id)
        .map_err(|error| failed("reserving fork source", error, json!({})))?;
    let operation = if request.resume_target.is_some() { lane.try_lock() } else { lane.reserve() }
        .map_err(|error| failed("reserving fork source", error, json!({})))?;
    let store = cutex::session::store::load_cutex_session_store()
        .map_err(|e| failed("loading the session store", e, json!({})))?;
    let key = cutex::session::service::cutex_session_key_for_user_id(&store, cutex_session_id).ok_or_else(|| {
        error(
            "session_not_found",
            "the durable cutex session does not exist",
            false,
            json!({ "cutexSessionId": cutex_session_id }),
        )
    })?;
    let source = store.sessions[&key].clone();
    if (request.recover_claude_receipt.is_some() || request.resume_target.is_some())
        && source.claude_session.is_none()
    {
        return Err(unsupported("Claude fork recovery requires a Claude source"));
    }
    if let Some((code, message, retryable)) =
        cutex::session::same_service_history_replay_error(&source.cutex_session_id)
            .map_err(|e| failed("checking fork history", e, json!({})))?
    {
        return Err(error(code, message, retryable, json!({})));
    }
    if cutex::management::v2::workspace_migrations::ensure_lifecycle_unheld(&source).is_err() {
        return Err(super::management_context::workspace_migration_pending());
    }
    if request.worktree.is_some() && !cutex::runtime::lifecycle::cutex_session_host_is_local(
        &source.host_id, &cutex::platform::host::current_host_name(),
    ) {
        return Err(unsupported("a session can only be forked on its own host"));
    }
    if let Some(profile) = request.profile.as_deref().or(source.profile.as_deref()) {
        use cutex::management::v2::feature_profiles::{require_agent_id, AgentRefusal};
        require_agent_id(profile).map_err(|_| AgentRefusal.user_input_error())?;
    }
    let roster = cutex::memory::load_agent_management_directory()
        .map_err(|error|failed("reading fork name scope",error,json!({})))?;
    let name_project = cutex::memory::project_for_session(&roster,&source.cutex_session_id);
    let _name_scope = cutex::agent_names::mutation_scope::enter(
        cutex::agent_names::NameScope::for_project(name_project.as_ref().map(|project|project.as_str())),
    );
    cutex::management::v2::session_fork::check_source_obligations(&source.cutex_session_id)?;
    if request.reminder_policy.is_limited() && !cutex::session::fork::fork_supports_limited_reminder(&source) {
        return Err(error(
            "fork_reminder_policy_unsupported", "This runtime cannot confirm fork reminder delivery",
            false, json!({}),
        ));
    }
    if (request.model.is_some() || request.reasoning_effort.is_some())
        && !cutex::session::fork::model_overrides_supported(&source)
    {
        return Err(error(
            "fork_model_overrides_unsupported", "This runtime cannot override model settings on fork",
            false, json!({}),
        ));
    }
    if source.dsh_session.is_some() {
        if request.worktree.is_some() {
            return Err(managed_worktrees::error(
                "worktree_runtime_unsupported", "this runtime does not support forking into a managed worktree", false,
            ));
        }
        return super::dsh_structure::fork(principal, &source, request, operation);
    }
    let target = request
        .profile
        .as_deref()
        .map(|profile| cutex::management::v2::profile_switch::fork_target(&source, profile))
        .transpose()?;
    if source.claude_session.is_some() {
        return super::claude_structure::fork(principal, cutex_session_id, &source, request, target.as_ref(), (&lane, operation));
    }
    if source.is_retired() {
        return Err(unsupported("restore the archived session before forking it"));
    }
    let Some(source_thread) = source.codex_session_id.clone() else {
        return Err(unsupported("the session has no native thread to fork"));
    };
    if !cutex::runtime::lifecycle::cutex_session_host_is_local(
        &source.host_id,
        &cutex::platform::host::current_host_name(),
    ) {
        return Err(unsupported("a session can only be forked on its own host"));
    }
    // The fork is made in the source's own native home; only a selected
    // deployment can give the new session a home of its own (without one,
    // adoption keeps sessions on the host's shared home).
    if source.explicit_launch.is_some()
        && cutex::launch::local_deployment::LocalDeployment::selected().ok().flatten().is_none()
    {
        return Err(unsupported(
            "forking a session with its own runtime home requires a selected local runtime deployment",
        ));
    }
    let agent = durable_agent(&source);
    let taken = |name: &str| {
        store.sessions.values().any(|record| {
            record.formal_agent_name.as_deref() == Some(name)
                || cutex::session::metadata::cutex_session_presented_name(record) == name
        })
    };
    let name = match &request.name {
        Some(name) => {
            if agent && store.sessions.values().any(|r| r.formal_agent_name.as_deref() == Some(name.as_str())) {
                return Err(error(
                    "invalid_request",
                    format!("an agent named {name} already exists"),
                    false,
                    json!({ "name": name }),
                ));
            }
            name.clone()
        }
        None => default_fork_name(&cutex::session::metadata::cutex_session_presented_name(&source), taken),
    };
    // Project of a durable source agent (inherited by the fork).
    let project = if agent {
        let id = cutex::role_revision::CutexSessionId::new(key.clone())
            .map_err(|_| failed("reading the project", "invalid cutex session id", json!({})))?;
        let state = super::management_context::management_agent_provider()
            .and_then(|provider| provider.store().snapshot())
            .map_err(|e| failed("reading the project", e, json!({})))?;
        state
            .agents
            .get(&id)
            .and_then(|record| cutex::agent_management::current_project_id(&state, record))
    } else {
        None
    };

    // Resolve the target model/effort before producing any native history.
    let mut defaults = fork_creation_defaults(&source, target.as_ref())
        .map_err(|e| failed("resolving target profile defaults", e, json!({})))?;
    let target_profile = target
        .as_ref()
        .map(|p| p.name.as_str())
        .or(source.profile.as_deref());
    if let Some((model, effort)) = resolve_fork_overrides(
        request, target.as_ref(), source.profile.as_deref(),
        defaults.as_ref().map(|values| values.model.as_str()),
        defaults.as_ref().and_then(|values| values.reasoning.as_deref()),
    )? {
        defaults = Some(target_creation_defaults(
            &source, target_profile.expect("validated account has a profile"), &model, effort,
        ));
    }
    let (mut worktree, operation) = prepare_fork_worktree(
        cutex_session_id, &source, request, &name, (&lane, operation),
    )?;
    let forked = fork_native(&source, &source_thread, request.after_turn_id.as_deref(), worktree.as_mut())
        .map_err(|mut failure| {
            if worktree.as_ref().is_some_and(|tree| tree.native_started())
                && failure.code == "session_fork_failed"
            {
                failure.outcome_unknown = true;
            }
            failure
        })?;
    drop(operation);
    let thread = forked.thread.clone();
    let partial = |step: &str, message: String, id: Option<&str>| {
        error(
            "session_setup_incomplete",
            format!("forked thread {thread} exists but {step} failed: {message}"),
            false,
            json!({ "threadId": thread, "cutexSessionId": id, "step": step }),
        )
    };
    // Adoption publishes the new agent to the owner roster. Commit the
    // creation-time preference and provenance before it can be started.
    let expected_id = cutex::session::identity::default_cutex_session_id_for_codex_session(&thread);
    if cutex::session::store::shared_session_row(&expected_id)
        .map_err(|e| partial("checking fork identity", format!("{e:#}"), None))?
        .is_some()
    {
        return Err(partial("checking fork identity", "the new native ID is already registered".into(), None));
    }
    let (history_bytes, size_warning) = cutex::session::fork::optional_history_bytes(
        cutex::session::fork::codex_history_bytes(&forked.home, &thread),
    );
    let origin = cutex::session::fork::ForkOrigin {
        source_session_id: key.clone(),
        source_profile: source.profile.clone(),
        target_profile: target_profile.map(str::to_owned),
        history_bytes: history_bytes.unwrap_or(0),
        cold_cache: target
            .as_ref()
            .is_some_and(|target| Some(target.name.as_str()) != source.profile.as_deref()),
    };
    cutex::session::fork::save_with_reminder(&expected_id, &origin, request.reminder_policy)
        .map_err(|e| partial("saving fork boundary", format!("{e:#}"), None))?;
    if let Ok(config) = cutex::config::store::load_codez_config_checked() {
        if let Err(e) = cutex::notify::session::session(
            &thread,
            cutex::notify::session::Change::Set(config.new_session_notification),
        ) {
            eprintln!("session fork: notification initialization failed for {thread}: {e:#}");
        }
    }
    let adopt_request = cutex::agent_management::HumanAdoptRequest {
        owner_created_native: true,
        session_only: !agent,
        creation_defaults: defaults,
        action_id: cutex::agent_management::AgentActionId::new(format!("session-fork-{thread}"))
            .map_err(|e| partial("adoption", e.to_string(), None))?,
        native_id: thread.clone(),
        cwd: forked.cwd.clone(),
        formal_name: name.clone(),
    };
    let adopted = super::management_context::adopt_forked_native(
        principal,
        &adopt_request,
        &forked.home,
        target_profile,
        &source,
    )
    .map_err(|e| partial("adoption", e.to_string(), None))?;
    let new_id = adopted.adopted.record.cutex_session_id.clone();
    if new_id != expected_id {
        return Err(partial("adoption", "the adopted session ID differs from the fork ID".into(), Some(&new_id)));
    }
    if let Some(message) = &adopted.error {
        return Err(partial("roster import", message.clone(), Some(&new_id)));
    }
    // Adopted into a home of its own (step 5): drop the source-home copy.
    super::session_delete::release_fork_copy(&source, &forked.home, &thread);
    follow_up(&new_id, "cutex/session/visibility/show", json!({}))
        .map_err(|message| partial("visibility", message, Some(&new_id)))?;
    if !agent {
        follow_up(&new_id, "cutex/session/metadata/update", json!({ "displayName": name }))
            .map_err(|message| partial("display name", message, Some(&new_id)))?;
    }
    if let Some(project) = project {
        use cutex::management::control_plane::{
            HumanManagementProjectMutationKind, HumanManagementProjectMutationRequest,
            HumanManagementProjectMutationSchema,
        };
        let member = cutex::role_revision::CutexSessionId::new(new_id.clone())
            .map_err(|_| partial("project membership", "invalid agent id".into(), Some(&new_id)))?;
        let summary = super::management_context::list_management_projects(principal)
            .map_err(|e| partial("project membership", e.to_string(), Some(&new_id)))?
            .projects
            .into_iter()
            .find(|candidate| candidate.project_id == project);
        if let Some(summary) = summary {
            let action_id = cutex::agent_management::AgentActionId::new(format!("fork-member:{new_id}"))
                .map_err(|e| partial("project membership", e.to_string(), Some(&new_id)))?;
            super::management_context::execute_management_project_mutation(
                principal,
                &HumanManagementProjectMutationRequest {
                    schema: HumanManagementProjectMutationSchema::V1,
                    action_id,
                    project_id: summary.project_id.clone(),
                    expected_authority_epoch: Some(summary.authority_epoch),
                    expected_project_revision: Some(summary.project_revision),
                    operation: HumanManagementProjectMutationKind::AddMember { cutex_session_id: member },
                },
            )
            .map_err(|e| partial("project membership", e.to_string(), Some(&new_id)))?;
        }
    }
    Ok(json!({
        "newCutexSessionId": new_id,
        "sourceThreadId": source_thread,
        "threadId": thread,
        "forkedThroughTurnId": forked.through_turn_id,
        "name": name,
        "profile":target_profile,"sourceProfile":source.profile,"historyBytes":history_bytes,"coldCache":origin.cold_cache,"forkBoundaryNote":origin.boundary_note(),
        "warnings":size_warning.into_iter().collect::<Vec<_>>(),
    }))
}

pub(super) fn prepare_fork_worktree<'lane>(
    scope: &str,
    source: &CutexSessionRecord,
    request: &SessionForkRequest,
    name: &str,
    (lane, operation): (&'lane OperationLane, OperationReservation<'lane>),
) -> Result<(Option<WorktreeReservation>, OperationReservation<'lane>), UserInputExecutionError> {
    let Some(options) = &request.worktree else { return Ok((None, operation)) };
    // The worktree request guard keeps this request unique. Git does not
    // require the source session lane, so a slow checkout must not block input.
    drop(operation);
    let worktree = managed_worktrees::prepare(
        scope, &request.request_id, name, std::path::Path::new(&source.cwd), options,
    )?;
    let operation = lane.reserve()
        .map_err(|err| failed("reserving fork source after checkout", err, json!({})))?;
    let current = cutex::session::store::shared_session_row(&source.cutex_session_id)
        .map_err(|err| failed("reading fork source after checkout", err, json!({})))?;
    if current.as_ref().is_some_and(|row| {
        cutex::management::v2::workspace_migrations::ensure_lifecycle_unheld(row).is_err()
    }) {
        return Err(super::management_context::workspace_migration_pending());
    }
    if !current.is_some_and(|current| current.durable_revision() == source.durable_revision()
        && current.app_server_thread_id() == source.app_server_thread_id())
    {
        return Err(error("worktree_conflict", "the source session changed during checkout", false,
            json!({ "cwd": worktree.cwd() })));
    }
    cutex::management::v2::session_fork::check_source_obligations(&source.cutex_session_id)?;
    Ok((Some(worktree), operation))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fork_overrides_use_the_effective_account_catalog() {
        let catalog = json!({"models":[
            {"id":"default", "requestModel":"native-default", "supportedReasoningEfforts":["high","low"]},
            {"id":"alternate", "requestModel":"native-alt", "supportedReasoningEfforts":["low"],
                "defaultReasoningEffort":"low"},
        ]});
        let base = SessionForkRequest::default();
        let select = |request: &SessionForkRequest, model: &str| {
            resolve_catalog_selection(&catalog, request, model, Some("native-default"), Some("high"))
        };
        assert_eq!(select(&base, "default").unwrap(), ("default".into(), Some("high".into())));
        assert_eq!(select(&base, "alternate").unwrap(), ("alternate".into(), Some("low".into())));
        assert_eq!(select(&base, "native-alt").unwrap(), ("alternate".into(), Some("low".into())));
        assert_eq!(select(&base, "missing").unwrap_err().code, "fork_model_unavailable");
        let low = SessionForkRequest { reasoning_effort: Some("low".into()), ..base.clone() };
        assert_eq!(select(&low, "native-default").unwrap(), ("default".into(), Some("low".into())));
        let high = SessionForkRequest { reasoning_effort: Some("high".into()), ..base };
        assert_eq!(select(&high, "native-alt").unwrap_err().code, "fork_reasoning_unavailable");
    }

    #[test]
    fn fork_creation_preserves_named_model_ids_and_their_context_windows() {
        use cutex::config::global_settings::ConfigValueUpdate;
        use cutex::profiles::{catalog_api, model_variants};

        const BASE: &str = "gpt-6-astra";
        let mut rows = vec![json!({
            "slug":BASE,"display_name":"Base","context_window":1000000,"max_context_window":1000000,
            "supported_reasoning_levels":[{"effort":"low"},{"effort":"high"}],"default_reasoning_level":"low",
        })];
        for (name, window) in [("Astra [400K]", 400_000), ("Astra [285K]", 285_000)] {
            let patch = catalog_api::ModelPatch {
                request_model: ConfigValueUpdate::Set(BASE.into()),
                context_window: ConfigValueUpdate::Set(window),
                ..Default::default()
            };
            model_variants::patch_row(&mut rows, name, &patch, true).unwrap();
        }
        model_variants::validate_bindings(&rows).unwrap();
        let models: Vec<_> = rows.iter()
            .map(|row| catalog_api::model_view(row, &Default::default(), &[]))
            .collect();
        let catalog = json!({"models":models});
        let source = CutexSessionRecord::new_at(
            "cutex.source".into(), None, "host".into(), "/tmp".into(),
            Some("source-profile".into()), "2026-10-24T00:00:00Z".into(),
        ).unwrap();
        for (id, window, expected_effort) in [
            (BASE, 1_000_000, "high"),
            ("Astra [400K]", 400_000, "low"),
            ("Astra [285K]", 285_000, "low"),
        ] {
            let request = SessionForkRequest {
                model: Some(id.into()),
                profile: Some("target-profile".into()),
                ..Default::default()
            };
            let (selected, effort) =
                resolve_catalog_selection(&catalog, &request, id, Some(BASE), Some("high")).unwrap();
            let defaults = target_creation_defaults(&source, "target-profile", &selected, effort);
            assert_eq!(defaults.profile, "target-profile");
            assert_eq!(defaults.model, id);
            assert_eq!(defaults.reasoning.as_deref(), Some(expected_effort));
            let chosen = models.iter().find(|entry| entry["id"] == defaults.model).unwrap();
            assert_eq!(chosen["effective"]["contextWindow"], window);
        }

        let request = SessionForkRequest { reasoning_effort: Some("high".into()), ..Default::default() };
        let selected = resolve_catalog_selection(
            &catalog, &request, "Astra [400K]", Some("Astra [400K]"), Some("low"),
        ).unwrap();
        assert_eq!(selected, ("Astra [400K]".into(), Some("high".into())));
    }

    #[test]
    fn fork_explicit_model_revalidates_inherited_effort() {
        let catalog = json!({"models":[
            {"id":"alias","requestModel":"native","supportedReasoningEfforts":["low"],"defaultReasoningEffort":"low"},
        ]});
        let request = SessionForkRequest { model: Some("alias".into()), ..Default::default() };
        let select = |request: &SessionForkRequest| {
            resolve_catalog_selection(&catalog, request, "alias", Some("native"), Some("high"))
        };
        assert_eq!(select(&request).unwrap(), ("alias".into(), Some("low".into())));
        let explicit = SessionForkRequest { reasoning_effort: Some("high".into()), ..request };
        assert_eq!(select(&explicit).unwrap_err().code, "fork_reasoning_unavailable");
    }

    #[test]
    fn adopted_codex_fork_measurement_failure_is_a_warning_not_an_error() {
        let missing=std::env::temp_dir().join(format!("fork-measure-{}",uuid::Uuid::new_v4()));
        let (bytes,warning)=cutex::session::fork::optional_history_bytes(cutex::session::fork::codex_history_bytes(&missing,&uuid::Uuid::new_v4().to_string()));
        assert!(bytes.is_none());
        assert_eq!(warning.unwrap()["code"],"fork_history_size_unavailable");
    }

    fn turns(spec: &[(&str, bool)]) -> Vec<TurnSummary> {
        spec.iter()
            .map(|(id, in_progress)| TurnSummary { id: id.to_string(), in_progress: *in_progress })
            .collect()
    }

    #[test]
    fn target_adoption_uses_target_defaults_and_source_permissions() {
        let mut source = CutexSessionRecord::new_at(
            "cutex.source".into(),
            None,
            "host".into(),
            "/tmp".into(),
            Some("source-profile".into()),
            "2026-10-24T00:00:00Z".into(),
        )
        .unwrap();
        source.model_defaults = Some("source-model".into());
        source.reasoning_defaults = Some("max".into());
        source.sandbox_mode = Some("workspace-write".into());
        source.approval_policy = Some("on-request".into());
        source.sandbox_network_access = Some(true);
        let defaults = target_creation_defaults(
            &source,
            "target-profile",
            "target-model",
            Some("low".into()),
        );
        let request = cutex::agent_management::HumanAdoptRequest {
            owner_created_native: false,
            session_only: false,
            creation_defaults: Some(defaults),
            action_id: cutex::agent_management::AgentActionId::new("fork-adoption-test").unwrap(),
            native_id: uuid::Uuid::new_v4().to_string(),
            cwd: source.cwd.clone(),
            formal_name: "fork".into(),
        };
        let defaults = request.creation_defaults.unwrap();
        assert_eq!(
            (
                defaults.profile.as_str(),
                defaults.model.as_str(),
                defaults.reasoning.as_deref()
            ),
            ("target-profile", "target-model", Some("low"))
        );
        assert_eq!(defaults.permissions.unwrap().sandbox, "workspace-write");
        assert_eq!(source.profile.as_deref(), Some("source-profile"));
        assert_eq!(source.model_defaults.as_deref(), Some("source-model"));
    }

    #[test]
    fn explicit_turn_must_exist_and_be_complete() {
        let history = turns(&[("t3", true), ("t2", false), ("t1", false)]);
        let boundary = fork_boundary(&history, Some("t2")).unwrap();
        assert_eq!(boundary.last_turn_id.as_deref(), Some("t2"));
        assert_eq!(boundary.through_turn_id.as_deref(), Some("t2"));
        assert_eq!(boundary.before_turn_id, None);
        assert_eq!(fork_boundary(&history, Some("t9")).unwrap_err().code, "turn_not_found");
        assert_eq!(fork_boundary(&history, Some("t3")).unwrap_err().code, "turn_in_progress");
    }

    #[test]
    fn default_boundary_is_the_newest_completed_turn() {
        let idle = turns(&[("t2", false), ("t1", false)]);
        let boundary = fork_boundary(&idle, None).unwrap();
        // Pinned: native must not fork a turn appended after the listing.
        assert_eq!(
            (boundary.last_turn_id.as_deref(), boundary.through_turn_id.as_deref()),
            (Some("t2"), Some("t2"))
        );
        assert_eq!(boundary.before_turn_id, None);
        let running = turns(&[("t3", true), ("t2", false)]);
        let boundary = fork_boundary(&running, None).unwrap();
        assert_eq!(boundary.last_turn_id.as_deref(), Some("t2"));
        let only_running = turns(&[("t1", true)]);
        let boundary = fork_boundary(&only_running, None).unwrap();
        assert_eq!(boundary.before_turn_id.as_deref(), Some("t1"));
        assert_eq!(boundary.through_turn_id, None);
        assert_eq!(
            fork_boundary(&[], None).unwrap(),
            ForkBoundary { last_turn_id: None, before_turn_id: None, through_turn_id: None }
        );
    }

    /// The private native lists the live runtime's running turn as
    /// `interrupted` (it has not loaded the thread); the runtime's active
    /// turn marks it running again, so it is left out of the default boundary
    /// and refused as an explicit one.
    #[test]
    fn live_runtime_turn_is_left_out_of_the_fork() {
        let mut listed = turns(&[("t3", false), ("t2", false), ("t1", false)]);
        mark_live_turn(&mut listed, None);
        mark_live_turn(&mut listed, Some("t9"));
        assert_eq!(listed, turns(&[("t3", false), ("t2", false), ("t1", false)]));
        mark_live_turn(&mut listed, Some("t3"));
        let boundary = fork_boundary(&listed, None).unwrap();
        assert_eq!(boundary.last_turn_id.as_deref(), Some("t2"));
        assert_eq!(boundary.through_turn_id.as_deref(), Some("t2"));
        assert_eq!(fork_boundary(&listed, Some("t3")).unwrap_err().code, "turn_in_progress");
        let mut first_turn = turns(&[("t1", false)]);
        mark_live_turn(&mut first_turn, Some("t1"));
        let boundary = fork_boundary(&first_turn, None).unwrap();
        assert_eq!((boundary.last_turn_id, boundary.before_turn_id.as_deref()), (None, Some("t1")));
    }

    #[test]
    fn native_running_turn_refusal_is_recognized() {
        let rpc = |code, message: &str| CatalogError::Rpc {
            method: "thread/fork".into(),
            error: cutex::app_server::protocol::RpcError { code, message: message.into(), data: None },
        };
        assert!(is_running_turn_refusal(&rpc(-32600, "lastTurnId 't3' identifies an in-progress turn")));
        assert!(is_running_turn_refusal(&rpc(
            -32603,
            "failed to fork thread: lastTurnId 't3' identifies an in-progress turn"
        )));
        assert!(!is_running_turn_refusal(&rpc(-32600, "lastTurnId 't3' not found")));
        assert!(!is_running_turn_refusal(&CatalogError::Transport("in-progress turn".into())));
    }

    #[test]
    fn creation_defaults_copy_profile_model_and_permissions() {
        let mut record = CutexSessionRecord::new_at(
            "cutex.src".into(),
            Some("018a0000-0000-7000-8000-000000000001".into()),
            "host".into(),
            "/tmp".into(),
            Some("work".into()),
            "2026-10-07T00:00:00Z".into(),
        )
        .unwrap();
        assert!(creation_defaults(&record).is_none(), "no model: keep adoption defaults");
        record.model_defaults = Some("gpt-x".into());
        record.reasoning_defaults = Some("high".into());
        let defaults = creation_defaults(&record).unwrap();
        assert_eq!((defaults.profile.as_str(), defaults.model.as_str()), ("work", "gpt-x"));
        assert_eq!(defaults.reasoning.as_deref(), Some("high"));
        assert!(defaults.permissions.is_none());
        record.sandbox_mode = Some("workspace-write".into());
        record.approval_policy = Some("on-request".into());
        record.sandbox_network_access = Some(true);
        let permissions = creation_defaults(&record).unwrap().permissions.unwrap();
        assert_eq!(permissions.sandbox, "workspace-write");
        assert_eq!(permissions.approval, "on-request");
        assert!(permissions.network_access);
    }
}

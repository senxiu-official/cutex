//! `ManagementRequestContext::delete_session`: permanent delete of a cutex
//! session (Management `cutex/session/delete`, and the delete-empty step of
//! `cutex/session/retire`).
//!
//! Order: refuse referenced/busy sessions before any side effect, write a
//! recovery copy (record + rollouts) under
//! `runtime/session-deletes/<UTC stamp>-<id>/`, stop a running runtime,
//! delete the native thread (native `thread/delete` on a private app-server
//! on the session's native home; when that native cannot be started, the
//! rollout files are moved into the recovery directory instead), then remove
//! the durable record, its IM projection, its queued input and its roster row.
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use cutex::catalog::{CatalogEndpoint, CatalogError};
use cutex::management::v2::session_delete::{SessionDeleteRequest, SessionStateGuard};
use cutex::management::v2::user_input::UserInputExecutionError;
use cutex::session::model::CutexSessionRecord;
use serde_json::{json, Value};

const TURNS_PROBE_TIMEOUT: Duration = Duration::from_secs(30);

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

fn failed(step: &str, error_text: impl std::fmt::Display) -> UserInputExecutionError {
    error(
        "session_delete_failed",
        format!("session delete failed while {step}: {error_text:#}"),
        true,
        json!({ "step": step }),
    )
}

/// Why a session is not "empty" (never received input), or `None` if it is.
/// Empty = a Codex session whose native thread has no turns and whose
/// Management input queue holds nothing. DSH/Claude sessions, sessions without a
/// bound thread and unreadable threads are never empty.
pub(crate) fn not_empty_reason(record: &CutexSessionRecord) -> Option<&'static str> {
    match cutex::personal_assistants::lifecycle::protects_session(&record.cutex_session_id, Some(record)) {
        Ok(false) => {},
        Ok(true) => return Some("personalAssistant"),
        Err(_) => return Some("unknown"),
    }
    if record.claude_session.is_some() || record.runtime_backend.is_acp() {
        return Some("unsupported");
    }
    let Some(thread) = record.codex_session_id.as_deref() else {
        return Some("noThread");
    };
    match cutex::management::v2::user_input::user_input_repository()
        .and_then(|queue| queue.snapshot(&record.cutex_session_id))
    {
        Ok(items) if items.is_empty() => {}
        Ok(_) => return Some("queuedInput"),
        Err(_) => return Some("unknown"),
    }
    // Cheap positive evidence first, so archiving a used offline session does
    // not start a native just to learn it is not empty.
    if super::session_history::native_home_for(Some(record))
        .ok()
        .and_then(|home| cutex::launch::native_history::current(&home, thread).ok())
        .is_some_and(|rollout| rollout_shows_turns(&rollout))
    {
        return Some("turns");
    }
    let params = json!({"threadId": thread, "sortDirection": "desc", "limit": 1, "itemsView": "summary"});
    let page = match super::app_server_runtime::runtime_manager().handle(&record.cutex_session_id) {
        Ok(handle) => handle
            .request_with_timeout("thread/turns/list", params, TURNS_PROBE_TIMEOUT)
            .map_err(anyhow::Error::from),
        Err(_) => isolated_endpoint(record)
            .and_then(|mut endpoint| Ok(endpoint.request("thread/turns/list", params)?)),
    };
    match page {
        Ok(page) => match page.get("data").and_then(Value::as_array) {
            Some(turns) if turns.is_empty() => None,
            Some(_) => Some("turns"),
            None => Some("unknown"),
        },
        Err(_) => Some("unknown"),
    }
}

/// A rollout that records a turn context or a model/user item has turns.
/// `false` only means "no evidence"; the native decides.
fn rollout_shows_turns(rollout: &Path) -> bool {
    const LARGE: u64 = 1024 * 1024;
    if std::fs::metadata(rollout).is_ok_and(|metadata| metadata.len() > LARGE) {
        return true;
    }
    std::fs::read_to_string(rollout).is_ok_and(|text| {
        text.contains(r#""type":"turn_context""#) || text.contains(r#""type":"response_item""#)
    })
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
fn isolated_endpoint(record: &CutexSessionRecord) -> anyhow::Result<cutex::catalog::OwnedStdioEndpoint> {
    let home = super::session_history::native_home_for(Some(record))?;
    super::session_history::isolated_endpoint(Some(record), &home)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn isolated_endpoint(_: &CutexSessionRecord) -> anyhow::Result<cutex::catalog::OwnedStdioEndpoint> {
    anyhow::bail!("a local native runtime requires Linux or Windows")
}

fn load(id: &str) -> Result<(String, CutexSessionRecord), UserInputExecutionError> {
    let store = cutex::session::store::load_cutex_session_store()
        .map_err(|error| failed("loading the session store", error))?;
    let key = cutex::session::service::cutex_session_key_for_user_id_including_retired(&store, id)
        .ok_or_else(|| {
            error(
                "session_not_found",
                "the durable cutex session does not exist",
                false,
                json!({ "cutexSessionId": id }),
            )
        })?;
    let record = store.sessions[&key].clone();
    Ok((key, record))
}

/// Everything that would dangle after the delete (empty object: nothing).
fn references(key: &str) -> Result<Value, UserInputExecutionError> {
    cutex::management::v2::session_delete::blocking_references(key)
        .map_err(|error| failed("checking references", error))
}

fn referenced_error(details: Value) -> UserInputExecutionError {
    cutex::management::v2::session_delete::referenced_error(details)
}

fn busy_error(message: &str, details: Value) -> UserInputExecutionError {
    error("session_busy", message, true, details)
}

/// `runtime/session-deletes/<UTC stamp>-<id>/`, private.
fn recovery_directory(key: &str) -> anyhow::Result<PathBuf> {
    prepare_recovery_directory(recovery_path(key)?)
}

fn recovery_path(key: &str) -> anyhow::Result<PathBuf> {
    let safe: String = key
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') { c } else { '_' })
        .collect();
    let directory = cutex::config::paths::runtime_dir()?
        .join("session-deletes")
        .join(format!("{}-{safe}", chrono::Utc::now().format("%Y%m%dT%H%M%S%.3fZ")));
    Ok(directory)
}

fn prepare_recovery_directory(directory: PathBuf) -> anyhow::Result<PathBuf> {
    std::fs::create_dir_all(&directory)?;
    #[cfg(windows)]
    cutex::platform::private_fs::secure_directory(&directory)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(directory)
}

/// Create abandon (docs/design/028): the native thread of an unfinished
/// create that has no durable session. Moves its rollout (and the history copy
/// `adopt_from` made under `runtime/light/agents/<thread>`) into a recovery
/// directory; returns one line per moved item. Nothing found is not an error.
pub(crate) fn move_abandoned_native_thread(action_id: &str, thread: &str) -> anyhow::Result<Vec<String>> {
    anyhow::ensure!(uuid::Uuid::parse_str(thread).is_ok(), "native thread id is not a UUID");
    let directory = recovery_directory(&format!("abandon-{action_id}"))?;
    let mut moved = Vec::new();
    let home = cutex::launch::local_deployment::LocalDeployment::source_home()?;
    if let Ok(rollout) = cutex::launch::native_history::current(&home, thread) {
        move_rollout_aside(&home, thread, &rollout, &directory).map_err(|error| anyhow::anyhow!("{}", error.message))?;
        moved.push(format!("native thread {thread}: history moved to {}", directory.join("moved").display()));
    }
    let light = cutex::config::paths::runtime_dir()?.join("light/agents").join(thread);
    if light.is_dir() {
        let target = directory.join("light-agent");
        std::fs::rename(&light, &target)?;
        moved.push(format!("native thread {thread}: adopted history copy moved to {}", target.display()));
    }
    if moved.is_empty() {
        moved.push(format!("native thread {thread}: no history found (nothing to move)"));
    } else {
        write_json(&directory.join("receipt.json"), &json!({"abandonedCreate": action_id, "nativeThread": thread, "moved": moved}))?;
    }
    Ok(moved)
}

fn write_json(path: &Path, value: &Value) -> anyhow::Result<()> {
    cutex::config::atomic::write_private_pretty_json_atomic(path, value, "session delete recovery")
}

/// Copies of the thread's rollout (and the ancestors it references) under
/// `<directory>/rollouts/`. Missing history (never materialized) is not an
/// error. Returns the current rollout path, if any.
fn backup_rollouts(home: &Path, thread: &str, directory: &Path) -> anyhow::Result<Option<PathBuf>> {
    let Ok(source) = cutex::launch::native_history::current(home, thread) else {
        return Ok(None);
    };
    let target = directory.join("rollouts");
    std::fs::create_dir_all(&target)?;
    for (index, path) in cutex::launch::native_history::recovery_sources(home, &source)?
        .iter()
        .enumerate()
    {
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| format!("rollout-{index}.jsonl"));
        let copy = target.join(format!("{index}-{name}"));
        std::fs::copy(path, &copy)
            .with_context(|| format!("could not copy {}", path.display()))?;
        std::fs::OpenOptions::new().write(true).open(&copy)?.sync_all()?;
    }
    Ok(Some(source))
}

enum NativeOutcome {
    Deleted,
    Moved,
    Nothing,
    /// The native started but has no `thread/delete` (internal: the caller
    /// falls back to moving storage, so it never reaches a receipt).
    Unsupported,
}

impl NativeOutcome {
    fn label(&self) -> &'static str {
        match self {
            Self::Deleted => "thread/delete",
            Self::Moved => "storageMove",
            Self::Nothing | Self::Unsupported => "none",
        }
    }
}

fn is_fork_reference(error: &CatalogError) -> bool {
    matches!(error, CatalogError::Rpc { error, .. } if error.message.contains("forked history still references"))
}

fn is_missing_native_history(error: &CatalogError, thread: &str) -> bool {
    matches!(error, CatalogError::Rpc { error, .. }
        if error.message.contains("thread not found")
            || (error.code == -32600 && error.message == format!("no rollout found for thread id {thread}")))
}

/// A native that predates `thread/delete` (old explicit-launch bundles, e.g.
/// r177-era sessions): `-32601`, or the app-server's `-32600` "unknown
/// variant" from request deserialization.
fn is_unsupported_method(error: &CatalogError) -> bool {
    matches!(error, CatalogError::Rpc { error, .. } if error.code == -32601
        || (error.code == -32600 && {
            let message = error.message.to_lowercase();
            message.contains("unknown variant") || message.contains("unknown method")
        }))
}

/// The left-behind copy of fork `candidate` in `home` (canonical), if it is
/// one: a fork made from storage (`cutex/session/fork`) is created in the
/// source's native home and then adopted into a home of its own,
/// `runtime/light/agents/<thread>`, whose `adoption.json` records that source
/// home as `history_home`. The copy left in the source home is no session's
/// history, yet its `history_base` still references the source's rollouts, so
/// native `thread/delete` of the source refused ("forked history still
/// references it") even after the fork itself was deleted. `None` when the
/// thread is not such a copy or a session record still uses it in `home`.
fn fork_leftover_copy(
    agents: &Path,
    home: &Path,
    store: &cutex::session::model::CutexSessionStore,
    candidate: &str,
) -> Option<PathBuf> {
    let adoption: Value =
        serde_json::from_slice(&std::fs::read(agents.join(candidate).join("adoption.json")).ok()?).ok()?;
    if adoption.get("native_id").and_then(Value::as_str) != Some(candidate) {
        return None;
    }
    let history_home = Path::new(adoption.get("history_home")?.as_str()?).canonicalize().ok()?;
    if history_home != home || agents.join(candidate).canonicalize().ok()? == home {
        return None;
    }
    let used_here = store.sessions.values().any(|record| {
        record.codex_session_id.as_deref() == Some(candidate)
            && super::session_history::native_home_for(Some(record))
                .ok()
                .and_then(|own| own.canonicalize().ok())
                .is_some_and(|own| own == home)
    });
    if used_here {
        return None;
    }
    cutex::launch::native_history::current(home, candidate).ok()
}

/// Left-behind fork copies in `home` (see [`fork_leftover_copy`]) whose
/// inherited history includes a rollout of `thread`.
fn fork_leftovers_referencing(
    home: &Path,
    thread: &str,
    store: &cutex::session::model::CutexSessionStore,
) -> Vec<(String, PathBuf)> {
    let (Ok(home), Ok(agents)) = (
        home.canonicalize(),
        cutex::config::paths::runtime_dir().map(|runtime| runtime.join("light").join("agents")),
    ) else {
        return Vec::new();
    };
    let Ok(entries) = std::fs::read_dir(&agents) else {
        return Vec::new();
    };
    let mut found = entries
        .filter_map(Result::ok)
        .filter_map(|entry| entry.file_name().to_str().map(str::to_owned))
        .filter(|name| name != thread && uuid::Uuid::parse_str(name).is_ok_and(|uuid| uuid.to_string() == *name))
        .filter_map(|candidate| {
            let rollout = fork_leftover_copy(&agents, &home, store, &candidate)?;
            let chain = cutex::launch::native_history::recovery_sources(&home, &rollout).ok()?;
            chain
                .iter()
                .skip(1)
                .any(|inherited| {
                    cutex::launch::native_history::metadata(inherited)
                        .is_ok_and(|meta| meta.get("id").and_then(Value::as_str) == Some(thread))
                })
                .then_some((candidate, rollout))
        })
        .collect::<Vec<_>>();
    found.sort();
    found
}

/// Native `thread/delete` of left-behind fork copies, each first copied to
/// `<backup>/fork-copies/` when given. A copy another copy inherits from is
/// retried after that one is gone. Returns how many are gone.
fn delete_fork_copies(
    endpoint: &mut dyn CatalogEndpoint,
    copies: &[(String, PathBuf)],
    backup: Option<&Path>,
) -> usize {
    let mut pending = Vec::new();
    for (thread, rollout) in copies {
        if let Some(backup) = backup {
            let target = backup.join("fork-copies");
            let saved = std::fs::create_dir_all(&target).and_then(|_| {
                std::fs::copy(rollout, target.join(rollout.file_name().unwrap_or_default())).map(|_| ())
            });
            if let Err(error) = saved {
                eprintln!("session delete: fork copy {thread} kept, no backup: {error}");
                continue;
            }
        }
        pending.push(thread.as_str());
    }
    let mut released = 0;
    loop {
        let before = released;
        pending.retain(|thread| match endpoint.request("thread/delete", json!({ "threadId": thread })) {
            Ok(_) => {
                released += 1;
                false
            }
            Err(native) if is_missing_native_history(&native, thread) => {
                released += 1;
                false
            }
            Err(native) if is_fork_reference(&native) => true,
            Err(native) => {
                eprintln!("session delete: fork copy {thread} not deleted: {native}");
                false
            }
        });
        if pending.is_empty() || released == before {
            break;
        }
    }
    released
}

/// After `cutex/session/fork` adopted `thread` into a home of its own: delete
/// the copy native `thread/fork` left in the source's home (`home`), so it no
/// longer keeps the source's history referenced. Best effort: a later delete
/// of the source releases a copy still left here.
pub(crate) fn release_fork_copy(source: &CutexSessionRecord, home: &Path, thread: &str) {
    let copy = (|| {
        let home = home.canonicalize().ok()?;
        let agents = cutex::config::paths::runtime_dir().ok()?.join("light").join("agents");
        let store = cutex::session::store::load_cutex_session_store().ok()?;
        fork_leftover_copy(&agents, &home, &store, thread)
    })();
    let Some(rollout) = copy else {
        return;
    };
    match isolated_endpoint(source) {
        Ok(mut endpoint) => {
            delete_fork_copies(&mut endpoint, &[(thread.to_string(), rollout)], None);
        }
        Err(error) => eprintln!("session fork: source-home copy of {thread} kept ({error:#})"),
    }
}

/// Native `thread/delete` of `thread` in `home`. A fork-reference refusal
/// caused only by copies earlier forks left in this home (also in homes
/// written before forks released them, see [`release_fork_copy`]) deletes
/// those copies (backed up under `directory`) and retries; a fork that still
/// lives on this home's history keeps the refusal.
fn delete_thread(
    endpoint: &mut dyn CatalogEndpoint,
    home: &Path,
    thread: &str,
    directory: &Path,
) -> Result<NativeOutcome, UserInputExecutionError> {
    let mut refusal = match endpoint.request("thread/delete", json!({ "threadId": thread })) {
        Ok(_) => return Ok(NativeOutcome::Deleted),
        Err(native) if is_fork_reference(&native) => native,
        Err(native) if is_missing_native_history(&native, thread) => return Ok(NativeOutcome::Nothing),
        Err(native) if is_unsupported_method(&native) => return Ok(NativeOutcome::Unsupported),
        Err(native) => return Err(failed("deleting the native thread", native)),
    };
    let copies = cutex::session::store::load_cutex_session_store()
        .map(|store| fork_leftovers_referencing(home, thread, &store))
        .unwrap_or_default();
    if !copies.is_empty() && delete_fork_copies(endpoint, &copies, Some(directory)) > 0 {
        match endpoint.request("thread/delete", json!({ "threadId": thread })) {
            Ok(_) => return Ok(NativeOutcome::Deleted),
            Err(native) if is_missing_native_history(&native, thread) => return Ok(NativeOutcome::Nothing),
            Err(native) if is_fork_reference(&native) => refusal = native,
            Err(native) => return Err(failed("deleting the native thread", native)),
        }
    }
    Err(referenced_error(json!({
        "nativeForkReferences": true,
        "message": refusal.to_string(),
    })))
}

fn delete_native(record: &CutexSessionRecord, directory: &Path) -> Result<NativeOutcome, UserInputExecutionError> {
    let Some(thread) = record.codex_session_id.as_deref() else {
        return Ok(NativeOutcome::Nothing);
    };
    let home = super::session_history::native_home_for(Some(record))
        .map_err(|error| failed("resolving the native home", error))?;
    let rollout = backup_rollouts(&home, thread, directory)
        .map_err(|error| failed("saving the recovery copy", error))?;
    let reason = match isolated_endpoint(record) {
        Ok(mut endpoint) => match delete_thread(&mut endpoint, &home, thread, directory)? {
            NativeOutcome::Unsupported => {
                // Stop the private native before its storage moves.
                drop(endpoint);
                "the native runtime has no thread/delete".to_string()
            }
            outcome => return Ok(outcome),
        },
        Err(spawn) => format!("{spawn:#}"),
    };
    // No usable native (an old explicit-launch bundle that is gone, changed
    // or predates thread/delete): move this thread's own rollout into the
    // recovery directory (state DB rows stay; native lists skip a thread
    // whose rollout is gone).
    eprintln!("session delete: native unavailable for {thread} ({reason}); moving storage");
    let Some(rollout) = rollout else {
        return Ok(NativeOutcome::Nothing);
    };
    move_rollout_aside(&home, thread, &rollout, directory)
}

/// Storage-move fallback for `thread` in `home`. Without a native there is no
/// reference index to refuse a fork that still reads this history, so the
/// rollouts of `home` are checked here: copies earlier forks left behind (no
/// session's history, see [`fork_leftover_copy`]) move along into
/// `fork-copies/`; any other rollout inheriting from `thread` refuses the
/// delete before anything moved.
fn move_rollout_aside(
    home: &Path,
    thread: &str,
    rollout: &Path,
    directory: &Path,
) -> Result<NativeOutcome, UserInputExecutionError> {
    let dependants = rollouts_inheriting_from(home, thread);
    let leftovers = if dependants.is_empty() {
        Vec::new()
    } else {
        cutex::session::store::load_cutex_session_store()
            .map(|store| fork_leftovers_referencing(home, thread, &store))
            .unwrap_or_default()
    };
    let leftover_paths = leftovers
        .iter()
        .filter_map(|(_, path)| path.canonicalize().ok())
        .collect::<Vec<_>>();
    let blocking = dependants
        .iter()
        .filter(|path| !leftover_paths.contains(path))
        .map(|path| path.display().to_string())
        .collect::<Vec<_>>();
    if !blocking.is_empty() {
        return Err(referenced_error(json!({
            "nativeForkReferences": true,
            "message": format!("forked history still references {thread}"),
            "rollouts": blocking,
        })));
    }
    let move_file = |source: &Path, target_dir: &Path| -> Result<(), UserInputExecutionError> {
        std::fs::create_dir_all(target_dir).map_err(|error| failed("moving storage", error))?;
        let target = target_dir.join(source.file_name().unwrap_or_default());
        std::fs::rename(source, &target)
            .or_else(|_| std::fs::copy(source, &target).and_then(|_| std::fs::remove_file(source)))
            .map_err(|error| failed("moving storage", error))
    };
    for leftover in &leftover_paths {
        move_file(leftover, &directory.join("fork-copies"))?;
    }
    move_file(rollout, &directory.join("moved"))?;
    Ok(NativeOutcome::Moved)
}

/// Rollouts in `home` (canonical paths) whose inherited history
/// (`session_meta.history_base`, transitively) includes `thread`.
fn rollouts_inheriting_from(home: &Path, thread: &str) -> Vec<PathBuf> {
    let mut pending = vec![home.join("sessions"), home.join("archived_sessions")];
    let mut parents = std::collections::HashMap::<String, String>::new();
    let mut paths = Vec::new();
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
                continue;
            }
            let Ok(meta) = cutex::launch::native_history::metadata(&path) else {
                continue;
            };
            let (Some(id), Some(base)) = (
                meta.get("id").and_then(Value::as_str),
                meta.pointer("/history_base/thread_id").and_then(Value::as_str),
            ) else {
                continue;
            };
            parents.insert(id.to_string(), base.to_string());
            paths.push((id.to_string(), path));
        }
    }
    let inherits = |id: &str| {
        let mut current = id;
        for _ in 0..=parents.len() {
            match parents.get(current) {
                Some(base) if base == thread => return true,
                Some(base) => current = base,
                None => return false,
            }
        }
        false
    };
    let mut found = paths
        .into_iter()
        .filter(|(id, _)| id != thread && inherits(id))
        .filter_map(|(_, path)| path.canonicalize().ok())
        .collect::<Vec<_>>();
    found.sort();
    found.dedup();
    found
}

/// Claude sessions keep their state in a private per-session directory.
fn move_claude_state(
    record: &CutexSessionRecord,
    directory: &Path,
    _guard: SessionStateGuard,
) -> Result<NativeOutcome, UserInputExecutionError> {
    let Some(_session) = &record.claude_session else {
        return Ok(NativeOutcome::Nothing);
    };
    let mut moved = false;
    let copies = cutex::runtime::claude::fork_history::session_delete_history(record)
        .map_err(|error| failed("locating the Claude native history", error))?;
    if !copies.is_empty() {
        let map = copies.iter().map(|copy| {
            let entries = copy.recovery_map().into_iter()
                .map(|(original, recovery)| json!({ "original": original, "recovery": recovery }))
                .collect::<Vec<_>>();
            Ok(json!({
                "originalTranscript": copy.transcript,
                "recoveryTranscript": copy.recovery_transcript()?,
                "entries": entries,
            }))
        }).collect::<anyhow::Result<Vec<_>>>()
            .map_err(|error| failed("preparing the Claude history recovery map", error))?;
        let path = directory.join("claude-history");
        std::fs::create_dir_all(&path)
            .map_err(|error| failed("creating the Claude history recovery directory", error))?;
        let manifest = path.join(format!("moves-{}.json", uuid::Uuid::new_v4().simple()));
        write_json(&manifest, &json!({ "copies": map }))
            .map_err(|error| failed("saving the Claude history recovery map", error))?;
    }
    // One plan for every account: a failure at any step, the session state included, puts
    // all moved history back so the session keeps its current transcript.
    let history = if copies.is_empty() {
        None
    } else {
        moved = true;
        Some(cutex::runtime::claude::fork_history::move_history_aside(&copies, &directory.join("claude-history"))
            .map_err(|error| failed(&format!("moving the Claude native history (recovery: {})", directory.display()), error))?)
    };
    #[cfg(windows)]
    let state = _guard.move_to(directory, "claude-state");
    #[cfg(not(windows))]
    let state = _session.state_dir.try_exists()
        .map_err(anyhow::Error::from)
        .and_then(|exists| {
            if exists {
                std::fs::rename(&_session.state_dir, directory.join("claude-state"))?;
            }
            Ok(exists)
        });
    match state {
        Ok(exists) => moved |= exists,
        Err(error) => {
            let step = format!("moving Claude session state (recovery: {})", directory.display());
            return Err(match history.map(|history| history.restore()) {
                Some(Err(restore)) => failed(&step, format!("{error:#}; {restore:#}")),
                _ => failed(&step, error),
            });
        }
    }
    Ok(if moved { NativeOutcome::Moved } else { NativeOutcome::Nothing })
}

/// Clear durable service references before removing the session record. On
/// failure the session remains addressable, so the existing delete entry can
/// retry (native deletion already treats missing threads/storage as success).
/// The existing recovery receipt records the unfinished stage across crashes.
fn clear_project_service_registrant(
    key: &str,
    receipt_path: &Path,
    receipt: &mut Value,
) -> Result<(), UserInputExecutionError> {
    receipt["status"] = json!("service_cleanup_pending");
    write_json(receipt_path, receipt)
        .map_err(|error| failed("recording pending service cleanup", error))?;
    cutex::services::store::ServiceStore::open_default()
        .map_err(|error| error.to_string())
        .and_then(|store| store.forget_registrant(key).map_err(|error| error.message))
        .map_err(|error_text| {
            let mut failure = failed("clearing project service registrant", error_text);
            failure.details["backupPath"] = json!(receipt_path.parent());
            failure.details["nativeDeleted"] = json!(true);
            failure
        })?;
    receipt["status"] = json!("services_cleaned");
    write_json(receipt_path, receipt)
        .map_err(|error| failed("recording completed service cleanup", error))?;
    Ok(())
}

pub(crate) fn delete_for_management(
    cutex_session_id: &str,
    request: &SessionDeleteRequest,
) -> Result<Value, UserInputExecutionError> {
    let lane = cutex::management::v2::user_input::session_input_lock(cutex_session_id)
        .map_err(|error| failed("reserving session deletion", error))?;
    let _operation = lane.reserve().map_err(|error| failed("reserving session deletion", error))?;
    let _guard = super::management_context::lock_session_mutations()?;
    let (key, record) = load(cutex_session_id)?;
    if cutex::management::v2::workspace_migrations::ensure_lifecycle_unheld(&record).is_err() {
        return Err(super::management_context::workspace_migration_pending());
    }
    if request.project_recovery.is_none() {
        let id = cutex::role_revision::CutexSessionId::new(key.clone())
            .map_err(|_| failed("checking project deletion", "invalid cutex session id"))?;
        let snapshot = cutex::agent_management::archive_authority_snapshot_shared()
            .map_err(|error| failed("checking project deletion", error))?;
        cutex::agent_management::ensure_agent_project_delete_inactive(&snapshot, &id)
            .map_err(|error| {
                let (code, message) = error.wire();
                self::error(&code, message, false, json!({ "cutexSessionId": key }))
            })?;
    }
    if cutex::personal_assistants::lifecycle::protects_session_for_delete(&key, &record)
        .map_err(|error| {
            if cutex::store::sqlite_contention::describe(&error).is_some() {
                self::error("session_delete_failed", "Personal Assistant state is busy. Retry deleting the session.", true,
                    json!({"step":"checking Personal Assistant binding","reason":"personalAssistantBusy","retryAction":"retry"}))
            } else {
                failed("checking Personal Assistant binding", error)
            }
        })? {
        if request.only_if_empty {
            return Ok(json!({"cutexSessionId":key,"deleted":false,"notEmptyReason":"personalAssistant"}));
        }
        return Err(error("personal_assistant_lifecycle_managed","Archive the whole Personal Assistant from its settings.",false,json!({"cutexSessionId":key})));
    }
    if let Some(expected) = request.expected_revision {
        if expected != record.durable_revision() {
            return Err(cutex::management::v2::session_delete::deletion_retry_after_refresh(super::management_context::session_revision_conflict(
                expected,
                record.durable_revision(),
            )));
        }
    }
    if !cutex::runtime::lifecycle::cutex_session_host_is_local(
        &record.host_id,
        &cutex::platform::host::current_host_name(),
    ) {
        return Err(error(
            "session_delete_unsupported",
            "a session can only be deleted on its own host",
            false,
            json!({ "hostId": record.host_id }),
        ));
    }
    if request.only_if_empty {
        if let Some(reason) = not_empty_reason(&record) {
            return Ok(json!({ "cutexSessionId": key, "deleted": false, "notEmptyReason": reason }));
        }
    }
    // r290 P10 (B7): refuse references before stopFirst can stop this session.
    let references = references(&key)?;
    if !references.is_null() {
        return Err(referenced_error(references));
    }
    // Busy: a launch in progress or a running turn.
    if let Err(error) = super::management_context::auto_clear_dead_launch_claim(&key) {
        // r271: the claim check only tried the busy host fence (this request
        // holds the session lane). Nothing was deleted; retry shortly.
        if cutex::asks::pause_admission::is_deferred(&error) {
            return Err(cutex::management::v2::server::admission_busy_user_input_error("route", error));
        }
        // audit3 P2-2 M2: the sweep's stop of this launch failed: say why.
        if let Some(failed) = cutex::management::v2::server::launch_stop_failed_user_input_error("route", &error) {
            return Err(failed);
        }
        eprintln!("session delete: launch claim check failed for {key}: {error:#}");
    }
    let (_, record) = load(&key)?;
    if record.app_server_launch_claim_id.is_some() {
        // r290 P10 (B7): a stopFirst delete waits (bounded) for the launch.
        return Err(busy_error("the runtime is being launched; retry when it settled", json!({ "launchInProgress": true, "reason": "launchInProgress", "canStopFirst": true })));
    }
    if let Some(turn) = super::app_server_runtime::runtime_manager()
        .status(&key)
        .ok()
        .flatten()
        .and_then(|status| status.active_turn_id)
    {
        // r290 P10 (B7): the owner can retry with `stopFirst: true`.
        return Err(busy_error(
            "a turn is running; stop it before deleting the session (or delete with stopFirst)",
            json!({ "activeTurnId": turn, "reason": "activeTurn", "canStopFirst": true }),
        ));
    }

    let (path, guard) = match &request.project_recovery {
        Some(recovery) => check_project_delete_storage(&record, recovery),
        None => SessionStateGuard::hold(&record)
            .and_then(|guard| Ok((recovery_path(&key)?, guard))),
    }
    .map_err(|error| failed("checking session storage", error))?;
    #[cfg(windows)]
    let (directory, _recovery_guard) = if record.dsh_session.is_some() || record.claude_session.is_some() {
        guard.prepare_recovery(&path).map(|(path, pin)| (path, Some(pin)))
    } else {
        prepare_recovery_directory(path).map(|path| (path, None))
    }.map_err(|error| failed("creating the recovery directory", error))?;
    #[cfg(not(windows))]
    let directory = prepare_recovery_directory(path)
        .map_err(|error| failed("creating the recovery directory", error))?;
    let receipt_path = directory.join("receipt.json");
    let mut receipt = json!({
        "cutexSessionId": key,
        "threadId": record.app_server_thread_id(),
        "status": "prepared",
        "startedAt": chrono::Utc::now().to_rfc3339(),
    });
    let recorded = serde_json::to_value(&record).map_err(|error| failed("saving the recovery copy", error))?;
    write_json(&directory.join("record.json"), &recorded)
        .and_then(|_| write_json(&receipt_path, &receipt))
        .map_err(|error| failed("saving the recovery copy", error))?;

    let archive_recovery = cutex::management::v2::archive_records::prepare_delete_recovery(
        &record, &directory,
    ).map_err(|error| failed("saving the archived recovery copy", error))?;
    if archive_recovery.as_ref().is_some_and(|recovery| recovery.saved()) {
        receipt["archiveHistory"] = json!("archive-history");
        write_json(&receipt_path, &receipt)
            .map_err(|error| failed("saving the archive recovery receipt", error))?;
    }

    let runtime_stopped = super::management_archive::archive_runtime_looks_online(&record)
        .map_err(|error| failed("checking the runtime", error))?;
    if runtime_stopped {
        super::management_context::stop_runtime_before_archive(&key)?;
    }
    let (_, record) = load(&key)?;
    #[cfg(windows)]
    guard.verify(&record).map_err(|error| failed("checking session state after stop", error))?;
    let native = if record.dsh_session.is_some() {
        match super::dsh_structure::move_state(&record, &directory, guard) {
            Ok(true) => Ok("dshState"),
            Ok(false) => Ok(NativeOutcome::Nothing.label()),
            Err(error) => Err(failed("moving the DSH agent state", error)),
        }
    } else if record.claude_session.is_some() {
        move_claude_state(&record, &directory, guard).map(|outcome| match outcome {
            NativeOutcome::Moved => "claudeState",
            other => other.label(),
        })
    } else {
        delete_native(&record, &directory).map(|outcome| outcome.label())
    };
    let native = match native {
        Ok(native) => native,
        Err(failure) => {
            receipt["status"] = json!("native_refused");
            receipt["error"] = json!(failure.message);
            let _ = write_json(&receipt_path, &receipt);
            return Err(failure);
        }
    };
    receipt["nativeDelete"] = json!(native);
    receipt["status"] = json!("native_deleted");
    let _ = write_json(&receipt_path, &receipt);
    if let (Some(recovery), Some(archive)) = (&request.project_recovery, &archive_recovery) {
        archive.finish_project_delete(&record, &recovery.retained_paths)
            .map_err(|error| failed("removing the owned archive copy", error))?;
    }

    clear_project_service_registrant(&key, &receipt_path, &mut receipt)?;

    // r271 (051 §2): from here until the roster row is gone (possibly by the
    // lane-free sweep), every roster/authority reader treats this id as gone.
    if let Err(error) = cutex::agent_management::pending_forget::mark(&key) {
        eprintln!("session delete: pending-forget marker for {key} not written: {error:#}");
    }
    let removed = cutex::session::store::remove_cutex_session_record(&record).inspect_err(|_| {
        let _ = cutex::agent_management::pending_forget::clear(&key);
    }).map_err(|error| {
        UserInputExecutionError {
            stage: "persistence".into(),
            code: "persistence_uncertain".into(),
            message: format!(
                "the native thread was deleted but the session record could not be removed: {error:#}; recovery copy: {}",
                directory.display()
            ),
            retryable: false,
            details: json!({ "resyncRequired": true, "backupPath": directory }),
            outcome_unknown: true,
        }
    })?;
    // Best-effort projections; the record is gone either way.
    if let Some(native_id) = removed.codex_session_id.as_deref() {
        if let Err(error) = cutex::session::im_bridge::remove_cutex_session_im_record(native_id) {
            eprintln!("session delete: IM projection cleanup failed for {key}: {error:#}");
        }
    }
    if let Err(error) = cutex::management::v2::user_input::user_input_repository()
        .and_then(|queue| queue.clear_session(&key))
    {
        eprintln!("session delete: queue cleanup failed for {key}: {error:#}");
    }
    if let Ok(id) = cutex::role_revision::CutexSessionId::new(key.clone()) {
        if let Err(error) = cutex::agent_management::AgentManagementProvider::open_default()
            .map_err(|error| anyhow::anyhow!("{error:#}"))
            .and_then(|provider| provider.forget_deleted_session(&id).map_err(anyhow::Error::from))
        {
            // r271: busy host fence under the lane; the lane-free sweep
            // removes the roster row once the fence is free.
            if error.downcast_ref::<cutex::agent_management::AgentManagementError>()
                .is_some_and(|error| matches!(error, cutex::agent_management::AgentManagementError::HostBusy(_)))
            {
                super::owner_admission::sweep_forget_deleted_session(&key);
            } else {
                eprintln!("session delete: roster cleanup failed for {key}: {error:#}");
            }
        }
    }
    for (label, result) in [
        ("activity", cutex::management::v2::activity::forget_deleted_session(&key)),
        ("usage", cutex::management::v2::usage::forget_deleted_session(&key)),
        ("interaction history", cutex::management::v2::interaction_history::forget_deleted_session(&key)),
    ] {
        if let Err(error) = result {
            eprintln!("session delete: {label} cleanup failed for {key}: {error:#}");
        }
    }
    cutex::notes::mark_session_deleted_default(&key);
    if let Err(error) = cutex::management::v2::claude_token_usage::remove(&key) {
        eprintln!("session delete: Claude token usage cleanup failed for {key}: {error:#}");
    }
    if let Err(error) = cutex::management::v2::claude_plan::remove(&key) {
        eprintln!("session delete: Claude plan cleanup failed for {key}: {error:#}");
    }
    let deleted_at = chrono::Utc::now().to_rfc3339();
    receipt["status"] = json!("complete");
    receipt["deletedAt"] = json!(deleted_at);
    if write_json(&receipt_path, &receipt).is_ok() && request.project_recovery.is_none() {
        if let Some(id) = receipt["threadId"].as_str() {
            cutex::management::v2::queue_deleted_home(&directory, &key, id);
        }
    }
    Ok(json!({
        "cutexSessionId": key,
        "deleted": true,
        "threadId": removed.app_server_thread_id(),
        "nativeDelete": native,
        "runtimeStopped": runtime_stopped,
        "backupPath": directory,
        "deletedAt": deleted_at,
    }))
}

fn check_project_delete_storage(
    record: &CutexSessionRecord,
    recovery: &cutex::management::v2::session_delete::ProjectRecovery,
) -> anyhow::Result<(PathBuf, SessionStateGuard)> {
    use cutex::management::v2::project_delete::ensure_record_storage_separate;
    let directory = cutex::management::v2::session_delete::project_recovery_path(&recovery.key)?;
    ensure_record_storage_separate(&directory, &recovery.retained_paths)?;
    let guard = cutex::management::v2::session_delete::check_project_member_storage(record, &recovery.retained_paths)?;
    Ok((directory, guard))
}

/// A Claude session with native history in a chosen account directory.
#[cfg(test)]
pub(crate) mod claude_history_fixture {
    use std::path::{Path, PathBuf};

    use cutex::session::model::{CutexSessionRecord, CutexSessionRuntimeBackend};

    pub(crate) fn record(id: &str, native: &str, claude_home: &Path) -> CutexSessionRecord {
        let state_dir = cutex::config::paths::runtime_dir().unwrap().join("claude/sessions").join(id);
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(claude_home).unwrap();
        let mut record = CutexSessionRecord::new_at(
            id.into(),
            None,
            cutex::platform::host::current_host_name(),
            claude_home.to_string_lossy().into_owned(),
            None,
            "2026-12-23T00:00:00Z".into(),
        )
        .unwrap();
        record.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        record.claude_session = Some(cutex::runtime::claude::ClaudeSession {
            deployment: cutex::runtime::claude::ClaudeDeployment {
                python: "python".into(),
                adapter_source: "adapter".into(),
                claude_cli: "claude".into(),
                claude_home: claude_home.to_path_buf(),
                tui_binary: "claude-tui".into(),
            },
            thread_id: format!("claude-{native}"),
            state_dir,
            model: "fixture".into(),
            effort: None,
            instructions: String::new(),
            allow_write: false,
            allow_exec: false,
            write_explicit: false,
            exec_explicit: false,
            native_session_id: Some(native.into()),
            connection_id: None,
            initial_permission_mode: None,
        });
        record
    }

    /// Transcript, sidecar with a nested subagent, `tasks/<id>` and `file-history/<id>`.
    /// Returns the four entries a deletion moves.
    pub(crate) fn seed(home: &Path, native: &str) -> Vec<PathBuf> {
        let project = home.join("projects").join("D--work");
        let transcript = project.join(format!("{native}.jsonl"));
        let sidecar = project.join(native);
        let tasks = home.join("tasks").join(native);
        let files = home.join("file-history").join(native);
        std::fs::create_dir_all(sidecar.join("subagents/workflows")).unwrap();
        std::fs::write(&transcript, format!("{{\"session\":\"{native}\"}}\n")).unwrap();
        std::fs::write(sidecar.join("subagents/workflows/agent-1.jsonl"), native).unwrap();
        for directory in [&tasks, &files] {
            std::fs::create_dir_all(directory).unwrap();
            std::fs::write(directory.join("1.json"), native).unwrap();
        }
        vec![transcript, sidecar, tasks, files]
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn archive_batch_http_preserves_director_and_rejects_a_concurrent_restore() {
        use std::{io::{Read, Write}, net::{TcpListener, TcpStream}};
        use cutex::{
            agent_management::{AgentManagementProvider, AgentManagementSchema, ProjectAuthorityRequest},
            http::server::read_simple_http_request,
            management::v2::server::handle_v2_request,
            session::{archive::commit_restore, model::{CutexSessionArchiveState, CutexSessionStore}, store},
        };
        let test = crate::cli_app::test_home::IsolatedTestHome::new("archive-batch-http").unwrap();
        let host = cutex::platform::host::current_host_name();
        let make = |id: &str| {
            let mut record = CutexSessionRecord::new(id.into(), None, host.clone(), test.root().display().to_string(), None).unwrap();
            record.agent_enabled = true;
            record.registration_class = cutex::agent_bus::model::AgentRegistrationClass::Persistent;
            record
        };
        let mut director = make("cutex.archive-director");
        let mut racing = make("cutex.archive-racing");
        let mut sessions = CutexSessionStore::default();
        for record in [&director,&racing] {
            sessions.sessions.insert(record.cutex_session_id.clone(), record.clone());
        }
        store::save_cutex_session_store(&sessions).unwrap();
        AgentManagementProvider::open_default().unwrap().bind_project_authority(&ProjectAuthorityRequest {
            schema:AgentManagementSchema::V1, action_id:cutex::agent_management::AgentActionId::new("test-archive-director").unwrap(),
            project_id:cutex::agent_management::ProjectId::new("test-archive-project").unwrap(),
            authorized_director_session:cutex::role_revision::CutexSessionId::new(director.cutex_session_id.clone()).unwrap(),
            expected_authorized_director_session:None, expected_authority_epoch:None,
            workspace_root: Some(std::env::temp_dir().to_string_lossy().into_owned()),
        }).unwrap();
        for record in [&mut director,&mut racing] {
            // Old data can still contain an archived Director. The actual
            // delete guard must consult authority even for this legacy row.
            record.archive_state = CutexSessionArchiveState::Retired;
            record.retired_at = Some("2026-01-01T00:00:00Z".into());
            sessions.sessions.insert(record.cutex_session_id.clone(), record.clone());
        }
        store::save_cutex_session_store(&sessions).unwrap();
        fn delete_with_restore(id: &str, request: &SessionDeleteRequest) -> Result<Value, UserInputExecutionError> {
            if id == "cutex.archive-racing" {
                let before = cutex::session::store::load_cutex_session_store().unwrap();
                let mut after = before.clone();
                let row = after.sessions.get_mut(id).unwrap();
                commit_restore(row, request.expected_revision.unwrap(), "2026-01-02T00:00:00Z".into()).unwrap();
                cutex::session::store::save_cutex_session_record(&before, &after, id).unwrap();
            }
            delete_for_management(id, request)
        }
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let serve = std::thread::spawn(move || {
            let (mut socket,_) = listener.accept().unwrap();
            socket.set_nonblocking(false).unwrap();
            let request = read_simple_http_request(&mut socket).unwrap();
            let mut ctx = crate::cli_app::management_context::management_request_context();
            ctx.delete_session = delete_with_restore;
            handle_v2_request(&mut socket, &request, None, Some("archive-test-owner"), ctx).unwrap();
        });
        let body = json!({"action":"delete","requestId":"guard-check","confirmation":"DELETE 2 ARCHIVED AGENTS",
            "items":[{"sessionId":director.cutex_session_id,"expectedRevision":director.durable_revision()},
                     {"sessionId":racing.cutex_session_id,"expectedRevision":racing.durable_revision()}]}).to_string();
        let mut client = TcpStream::connect(addr).unwrap();
        client.set_read_timeout(Some(std::time::Duration::from_secs(10))).unwrap();
        write!(client, "POST /v2/sessions/archive-batch HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer archive-test-owner\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}", body.len(), body).unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).unwrap();
        serve.join().unwrap();
        let (headers,data) = response.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
        let reply: Value = serde_json::from_str(data).unwrap();
        assert_eq!(reply["items"][0]["error"]["code"], "session_referenced", "{reply}");
        assert_eq!(reply["items"][0]["error"]["details"]["blockingReferences"],
            json!([{"kind":"directorAuthority","projectId":"test-archive-project"}]));
        assert_eq!(reply["items"][1]["error"]["code"], "revision_conflict", "{reply}");
        let surviving = store::load_cutex_session_store().unwrap();
        assert!(surviving.sessions[&director.cutex_session_id].is_retired());
        assert!(surviving.sessions[&racing.cutex_session_id].is_active());
    }

    use super::*;

    #[test]
    fn archive_batch_deletes_reviewed_members_then_account_in_one_request() {
        use cutex::profiles::lifecycle::{create_profile, NewProfile, NewProfileKind};
        use cutex::session::{model::{CutexSessionArchiveState, CutexSessionStore}, store};
        use std::{io::{Read, Write}, net::{TcpListener, TcpStream}};

        let home = crate::cli_app::test_home::IsolatedTestHome::new("archive-profile-batch").unwrap();
        let target = create_profile(&NewProfile {
            name: "archive-batch-fixture".into(), kind: NewProfileKind::Claude,
            preset: None, base_url: None, model: None, api_key: None,
        }).unwrap();
        let mut sessions = CutexSessionStore::default();
        for id in ["cutex.archive-account-one", "cutex.archive-account-two"] {
            let mut row = CutexSessionRecord::new(id.into(), None, cutex::platform::host::current_host_name(),
                home.root().to_string_lossy().into_owned(), Some(target.name.clone())).unwrap();
            row.registration_class = cutex::agent_bus::model::AgentRegistrationClass::Persistent;
            row.agent_enabled = true;
            row.archive_state = CutexSessionArchiveState::Retired;
            row.retired_at = Some("2026-01-01T00:00:00Z".into());
            sessions.sessions.insert(id.into(), row);
        }
        store::save_cutex_session_store(&sessions).unwrap();

        fn submit(body: &Value) -> (String, Value) {
            let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
            let address = listener.local_addr().unwrap();
            let thread = std::thread::spawn(move || {
                let (mut socket, _) = listener.accept().unwrap();
                let request = cutex::http::server::read_simple_http_request(&mut socket).unwrap();
                let context = crate::cli_app::management_context::management_request_context();
                cutex::management::v2::server::handle_v2_request(&mut socket, &request, None, Some("archive-test-owner"), context).unwrap();
            });
            let body = body.to_string();
            let mut client = TcpStream::connect(address).unwrap();
            client.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            write!(client, "POST /v2/sessions/archive-batch HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer archive-test-owner\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}", body.len(), body).unwrap();
            let mut response = String::new();
            client.read_to_string(&mut response).unwrap();
            thread.join().unwrap();
            let (headers, body) = response.split_once("\r\n\r\n").unwrap();
            (headers.lines().next().unwrap().into(), serde_json::from_str(body).unwrap())
        }

        let items: Vec<_> = sessions.sessions.values().filter(|row| row.is_retired()).map(|row| json!({
            "sessionId":row.cutex_session_id, "expectedRevision":row.durable_revision()
        })).collect();
        let request = json!({"requestId":"archive-account-1", "action":"delete", "deleteProfileId":target.id,
            "confirmation":"DELETE 2 ARCHIVED AGENTS AND ACCOUNT", "items":items});
        let mut stale = request.clone();
        stale["requestId"] = json!("archive-account-stale");
        stale["items"][1]["expectedRevision"] = json!(items[1]["expectedRevision"].as_u64().unwrap() + 1);
        let (status, blocked) = submit(&stale);
        assert!(status.starts_with("HTTP/1.1 200"), "{status}: {blocked}");
        assert_eq!(blocked["profileDelete"]["error"]["code"], "archive_profile_preflight_failed");
        assert_eq!(blocked["items"][0]["error"]["details"]["retryAction"], "refreshAndRetry");
        assert_eq!(store::load_cutex_session_store().unwrap().sessions.len(), 2);

        let (_, result) = submit(&request);
        assert_eq!(result["profileDelete"]["result"]["deleted"]["id"], target.id, "{result}");
        assert!(result["items"].as_array().unwrap().iter().all(|item| item["result"]["deleted"] == true));
        assert!(store::load_cutex_session_store().unwrap().sessions.is_empty());
        assert_eq!(submit(&request).1, result, "already deleted members and account replay from the receipt");
    }

    fn request_account_batch(query: &str, body: Option<&Value>) -> (u16, Value) {
        request_account_lifecycle("/v2/sessions/archive-batch", query, body,
            crate::cli_app::management_context::management_request_context())
    }

    fn request_account_lifecycle(path: &str, query: &str, body: Option<&Value>, context: cutex::management::server::ManagementRequestContext) -> (u16, Value) {
        use std::{io::{Read, Write}, net::{TcpListener, TcpStream}};

        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let thread = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let request = cutex::http::server::read_simple_http_request(&mut socket).unwrap();
            cutex::management::v2::server::handle_v2_request(
                &mut socket, &request, None, Some("archive-test-owner"), context,
            ).unwrap();
        });
        let method = if body.is_some() { "POST" } else { "GET" };
        let body = body.map(Value::to_string).unwrap_or_default();
        let mut client = TcpStream::connect(address).unwrap();
        client.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
        write!(client, "{method} {path}{query} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer archive-test-owner\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).unwrap();
        thread.join().unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
        (status, serde_json::from_str(body).unwrap())
    }

    #[test]
    fn confirmed_account_cleanup_archives_empty_agent_and_clears_default() {
        use cutex::profiles::lifecycle::{create_profile, NewProfile, NewProfileKind};
        use cutex::session::{model::CutexSessionStore, store};

        let home = crate::cli_app::test_home::IsolatedTestHome::new("account-cleanup-offline").unwrap();
        let account = create_profile(&NewProfile {
            name: "account-cleanup-offline".into(), kind: NewProfileKind::Claude,
            preset: None, base_url: None, model: None, api_key: None,
        }).unwrap();
        cutex::config::store::update_codez_config(|config| {
            config.default_profile = Some(account.name.clone());
            config.archive_delete_empty = true;
            Ok(())
        }).unwrap();
        let id = "cutex.account-cleanup-offline";
        let mut row = CutexSessionRecord::new(id.into(), None, cutex::platform::host::current_host_name(),
            home.root().display().to_string(), Some(account.name.clone())).unwrap();
        row.registration_class = cutex::agent_bus::model::AgentRegistrationClass::Persistent;
        row.agent_enabled = true;
        let mut sessions = CutexSessionStore::default();
        sessions.sessions.insert(id.into(), row);
        store::save_cutex_session_store(&sessions).unwrap();

        let path = "/v2/sessions/archive-batch/account-cleanup";
        let context = crate::cli_app::management_context::management_request_context();
        let query = format!("?profileId={}", account.id);
        let (status, preview) = request_account_lifecycle(path, &query, None, context);
        assert_eq!(status, 200, "{preview}");
        assert_eq!(preview["ready"], true, "{preview}");
        assert_eq!(preview["plan"]["members"][0]["actions"], json!(["archive"]));
        assert_eq!(preview["plan"]["settings"]["clearDefaultProfile"], true);
        let request = json!({"action":"execute","profileId":account.id,"requestId":"cleanup-offline-http",
            "planToken":preview["planToken"],"confirmation":preview["confirmation"]});
        let (status, receipt) = request_account_lifecycle(path, "", Some(&request), context);
        assert_eq!(status, 200, "{receipt}");
        assert_eq!(receipt["status"], "completed", "{receipt}");
        assert_eq!(receipt["steps"][0]["action"], "archive");
        assert!(store::shared_session_row(id).unwrap().unwrap().is_retired());
        assert!(cutex::profiles::store::account_by_id(&account.id).unwrap().is_none());
        assert!(cutex::config::store::load_codez_config().default_profile.is_none());
        assert_eq!(request_account_lifecycle(path, "?requestId=cleanup-offline-http", None, context), (200, receipt));
    }

    const CLEANUP_TEST_AGENT: &str = "cutex.account-cleanup-running";
    const CLEANUP_TEST_THREAD: &str = "11111111-2222-4333-8444-555555555555";
    static CLEANUP_TEST_STAGE: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

    struct CleanupTestBus {
        port: u16,
        stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
        thread: Option<std::thread::JoinHandle<()>>,
    }

    impl CleanupTestBus {
        fn start() -> Self {
            use std::sync::atomic::Ordering::SeqCst;

            let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
            listener.set_nonblocking(true).unwrap();
            let port = listener.local_addr().unwrap().port();
            let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let running = stop.clone();
            let thread = std::thread::spawn(move || {
                while !running.load(SeqCst) {
                    match listener.accept() {
                        Ok((mut socket, _)) => {
                            socket.set_nonblocking(false).unwrap();
                            socket.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
                            let Ok(request) = cutex::http::server::read_simple_http_request(&mut socket) else { continue; };
                            let (status, reason, body) = if request.method == "GET" && request.path == "/api/agents" {
                                (200, "OK", json!([]))
                            } else { (404, "Not Found", Value::Null) };
                            let _ = cutex::http::server::write_json_response(&mut socket, status, reason, &body);
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => std::thread::sleep(Duration::from_millis(10)),
                        Err(error) => panic!("private cleanup Agent Bus fixture failed: {error}"),
                    }
                }
            });
            Self { port, stop, thread: Some(thread) }
        }
    }

    impl Drop for CleanupTestBus {
        fn drop(&mut self) {
            self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            self.thread.take().unwrap().join().unwrap();
        }
    }

    fn cleanup_test_status(id: &str) -> anyhow::Result<Option<cutex::app_server::manager::AppServerManagedRuntimeStatus>> {
        let stage = CLEANUP_TEST_STAGE.load(std::sync::atomic::Ordering::SeqCst);
        if id != CLEANUP_TEST_AGENT || stage == 3 { return Ok(None); }
        let row = cutex::session::store::shared_session_row(id)?.unwrap();
        Ok(Some(cutex::app_server::manager::AppServerManagedRuntimeStatus {
            claude_diagnostics: None, background_work: None, cutex_session_id: id.into(), thread_id: CLEANUP_TEST_THREAD.into(),
            runtime_generation: row.runtime_generation, connected: true,
            active_turn_id: (stage == 0).then(|| "reviewed-turn".into()), active_turn_observed_at: None,
            thread_status: Some(json!({"type":if stage == 0 { "active" } else { "idle" }})), thread_status_observed_at: None,
            thread_settings: None, thread_settings_source: None, thread_settings_complete: false, thread_settings_observed_at: None,
            runtime_workspace_roots: None, instruction_sources: None, resume_snapshot_observed_at: None,
            same_service_context_v1: false,
            work: Default::default(),
            event_method_counts: Default::default(), initialized_user_agent: None, last_event_at: None, last_error: None,
        }))
    }

    fn cleanup_test_interrupt(id: &str, thread: &str, owner: bool, turn: Option<&str>) -> Result<Option<String>, UserInputExecutionError> {
        use cutex::profiles::cleanup_admission::{self, Busy};
        use cutex::session::store;
        use std::sync::atomic::Ordering::SeqCst;

        assert_eq!((id, thread, owner, turn), (CLEANUP_TEST_AGENT, CLEANUP_TEST_THREAD, true, Some("reviewed-turn")));
        assert!(cleanup_admission::admit_session(id).err().unwrap().is::<Busy>());
        let before = store::load_cutex_session_store().unwrap();
        let existing = &before.sessions[id];
        let late = "cutex.account-cleanup-late";
        let record = CutexSessionRecord::new(late.into(), None, existing.host_id.clone(), existing.cwd.clone(), existing.profile.clone()).unwrap();
        let mut after = before.clone();
        after.sessions.insert(late.into(), record);
        assert!(store::save_cutex_session_record(&before, &after, late).unwrap_err().is::<Busy>());
        assert_eq!(CLEANUP_TEST_STAGE.swap(1, SeqCst), 0);
        Ok(Some("reviewed-turn".into()))
    }

    fn cleanup_test_offline(id: &str, method: &str, params: Value) -> Result<Value, UserInputExecutionError> {
        if method != "cutex/runtime/offline-cleanup" {
            return crate::cli_app::management_context::mutate_management_v2_session(id, method, params);
        }
        assert_eq!(params["requireIdle"], true);
        let stage = CLEANUP_TEST_STAGE.load(std::sync::atomic::Ordering::SeqCst);
        assert!(stage == 1 || stage == 2);
        if stage == 2 {
            return Err(error("runtime_stop_failed", "fixture offline failure", true, json!({})));
        }
        CLEANUP_TEST_STAGE.store(3, std::sync::atomic::Ordering::SeqCst);
        let before = cutex::session::store::load_cutex_session_store().unwrap();
        if before.sessions[id].app_server_runtime.is_some() {
            let mut after = before.clone();
            after.sessions.get_mut(id).unwrap().app_server_runtime = None;
            cutex::session::store::save_cutex_session_record(&before, &after, id).unwrap();
        }
        Ok(json!({"status":"offline", "runtimeGeneration":params["expectedRuntimeGeneration"]}))
    }

    #[test]
    fn confirmed_account_cleanup_interrupts_reviewed_turn_and_releases_lock_after_failure() {
        use cutex::profiles::lifecycle::{create_profile, NewProfile, NewProfileKind};
        use cutex::session::{model::CutexSessionStore, store};
        use std::sync::atomic::Ordering::SeqCst;

        let home = crate::cli_app::test_home::IsolatedTestHome::new("account-cleanup-running").unwrap();
        let bus = CleanupTestBus::start();
        cutex::config::store::update_codez_config(|config| {
            config.agent_bus_port = Some(bus.port);
            config.agent_bus_token = Some("cleanup-test-bus-token".into());
            Ok(())
        }).unwrap();
        let account = create_profile(&NewProfile {
            name: "account-cleanup-running".into(), kind: NewProfileKind::Claude,
            preset: None, base_url: None, model: None, api_key: None,
        }).unwrap();
        let mut row = CutexSessionRecord::new(CLEANUP_TEST_AGENT.into(), Some(CLEANUP_TEST_THREAD.into()),
            cutex::platform::host::current_host_name(), home.root().display().to_string(), Some(account.name.clone())).unwrap();
        row.registration_class = cutex::agent_bus::model::AgentRegistrationClass::Persistent;
        row.agent_enabled = true;
        let mut sessions = CutexSessionStore::default();
        sessions.sessions.insert(CLEANUP_TEST_AGENT.into(), row);
        store::save_cutex_session_store(&sessions).unwrap();
        CLEANUP_TEST_STAGE.store(0, SeqCst);
        let context = cutex::management::server::ManagementRequestContext {
            interrupt_active_turn: |id, thread, owner, expected| {
                let result = cleanup_test_interrupt(id, thread, owner, expected)?;
                CLEANUP_TEST_STAGE.store(2, SeqCst);
                Ok(result)
            },
            load_runtime_status: cleanup_test_status,
            mutate_session: cleanup_test_offline,
            ..crate::cli_app::management_context::management_request_context()
        };
        let path = "/v2/sessions/archive-batch/account-cleanup";
        let query = format!("?profileId={}", account.id);
        let side_chat_context = cutex::management::server::ManagementRequestContext {
            side_chat: |_, action, _| {
                assert_eq!(action, "list");
                Ok(json!({"chats":[{"id":"busy-side-chat","status":"running"}]}))
            },
            ..context
        };
        let (_, blocked) = request_account_lifecycle(path, &query, None, side_chat_context);
        assert_eq!(blocked["ready"], false, "{blocked}");
        assert_eq!(blocked["plan"]["members"][0]["blocker"], "side_chat_active");
        let (status, preview) = request_account_lifecycle(path, &query, None, context);
        assert_eq!(status, 200, "{preview}");
        assert_eq!(preview["plan"]["members"][0]["actions"], json!(["interruptTurn","takeOffline","archive"]), "{preview}");
        let request_for = |id: &str, plan: &Value| json!({"action":"execute","profileId":account.id,"requestId":id,
            "planToken":plan["planToken"],"confirmation":plan["confirmation"]});
        let (status, receipt) = request_account_lifecycle(path, "", Some(&request_for("cleanup-fails", &preview)), context);
        assert_eq!(status, 409, "{receipt}");
        assert_eq!(receipt["steps"][0]["action"], "holdDelegationDelivery", "{receipt}");
        assert_eq!(receipt["steps"][1]["action"], "interruptTurn", "{receipt}");
        assert_eq!(receipt["error"]["code"], "runtime_stop_failed");
        assert!(cutex::profiles::cleanup_admission::admit_profile(&account.id).is_ok());
        assert!(cutex::profiles::store::account_by_id(&account.id).unwrap().is_some());
        assert!(!store::shared_session_row(CLEANUP_TEST_AGENT).unwrap().unwrap().is_retired());

        CLEANUP_TEST_STAGE.store(0, SeqCst);
        let cancelling_context = cutex::management::server::ManagementRequestContext {
            interrupt_active_turn: |id, thread, owner, expected| {
                let interrupted = cleanup_test_interrupt(id, thread, owner, expected)?;
                let context = crate::cli_app::management_context::management_request_context();
                let (status, response) = request_account_lifecycle("/v2/sessions/archive-batch/account-cleanup", "",
                    Some(&json!({"action":"cancel","requestId":"cleanup-cancel"})), context);
                assert_eq!(status, 202, "{response}");
                Ok(interrupted)
            },
            ..context
        };
        let (_, preview) = request_account_lifecycle(path, &query, None, cancelling_context);
        let (status, cancelled) = request_account_lifecycle(path, "", Some(&request_for("cleanup-cancel", &preview)), cancelling_context);
        assert_eq!(status, 200, "{cancelled}");
        assert_eq!(cancelled["status"], "cancelled");
        assert_eq!(cancelled["steps"][0]["action"], "holdDelegationDelivery");
        assert_eq!(cancelled["steps"][1]["action"], "interruptTurn");
        assert!(cutex::profiles::cleanup_admission::admit_profile(&account.id).is_ok());

        CLEANUP_TEST_STAGE.store(0, SeqCst);
        let (_, preview) = request_account_lifecycle(path, &query, None, context);
        assert_eq!(preview["plan"]["members"][0]["actions"], json!(["interruptTurn","takeOffline","archive"]));
        CLEANUP_TEST_STAGE.store(1, SeqCst);
        let (status, receipt) = request_account_lifecycle(path, "", Some(&request_for("cleanup-retry", &preview)), context);
        assert_eq!(status, 200, "{receipt}");
        assert_eq!(receipt["steps"][0]["outcome"], "alreadyFinished");
        assert_eq!(receipt["steps"][1]["action"], "takeOffline");
        assert_eq!(receipt["steps"][2]["action"], "archive");
        assert!(store::shared_session_row(CLEANUP_TEST_AGENT).unwrap().unwrap().is_retired());
        assert!(cutex::profiles::store::account_by_id(&account.id).unwrap().is_none());
    }

    #[test]
    fn account_cleanup_keeps_a_reconfigured_member_and_its_delegation() {
        use cutex::asks::{model::{AskBody, AskOptions, Requester}, store::{AskStore, NewAsk}};
        use cutex::management::v2::user_input::{parse_user_input_submit_params, user_input_repository};
        use cutex::profiles::lifecycle::{create_profile, NewProfile, NewProfileKind};
        use cutex::session::{model::CutexSessionStore, store};
        use std::sync::atomic::Ordering::SeqCst;

        let home = crate::cli_app::test_home::IsolatedTestHome::new("account-cleanup-reconfigured").unwrap();
        let make = |name: &str| create_profile(&NewProfile { name:name.into(),kind:NewProfileKind::Claude,
            preset:None,base_url:None,model:None,api_key:None }).unwrap();
        let old = make("cleanup-old-runtime");
        let new = make("cleanup-configured-account");
        let id = CLEANUP_TEST_AGENT;
        let mut row = CutexSessionRecord::new(id.into(), Some(CLEANUP_TEST_THREAD.into()),
            cutex::platform::host::current_host_name(), home.root().display().to_string(), Some(new.name.clone())).unwrap();
        row.registration_class = cutex::agent_bus::model::AgentRegistrationClass::Persistent;
        row.agent_enabled = true;
        row.app_server_runtime = Some(serde_json::from_value(json!({
            "transport":"loopback_web_socket","endpoint":"ws://127.0.0.1:1","pid":1,
            "runtime_dir":home.root(),"launched_profile":old.name,"launched_profile_id":old.id,
            "diagnostic_journal_path":home.root().join("journal"),"schema_version":"fixture","schema_sha256":"fixture",
            "started_at":"2026-10-07T00:00:00Z"
        })).unwrap());
        let mut sessions = CutexSessionStore::default();
        sessions.sessions.insert(id.into(), row);
        store::save_cutex_session_store(&sessions).unwrap();
        let asks = AskStore::open_default().unwrap();
        let text = "Continue on the new account";
        let ask_id = asks.with_state(|state| state.create_ask(NewAsk {
            owner_project:None,ask_id:None,action_id:"cleanup-unsettled-ask".into(),requester:Requester::Owner,
            target_cutex_session_id:id.into(),target_name:None,project_id:None,title:None,
            body:AskBody {text:text.into(),text_artifact:None,text_bytes:text.len(),text_sha256:cutex::asks::sha256_hex(text.as_bytes()),attachments:vec![]},
            options:AskOptions::default(),follow_up_of:None,parent_ask:None,gate:None,
        },chrono::Utc::now()).unwrap().0.ask_id).unwrap();
        let queue = user_input_repository().unwrap();
        let params = parse_user_input_submit_params(&json!({
            "clientUserMessageId":"cleanup-pending-input",
            "origin":{"kind":"other","clientId":"desktop"},"strategy":"queue",
            "input":[{"type":"text","text":"Continue after cleanup","text_elements":[]}]
        })).unwrap();
        queue.enqueue_from_submit(id, CLEANUP_TEST_THREAD, "cleanup-pending-input", &params).unwrap();
        let ask_pause = || asks.inspect(|state| state.pauses.get(id).cloned()).unwrap();
        let input_pause = || queue.pause_state(id).unwrap();
        let context = cutex::management::server::ManagementRequestContext {
            interrupt_active_turn: |id, _, _, expected| {
                assert_eq!(expected, Some("reviewed-turn"));
                assert!(AskStore::open_default().unwrap().inspect(|state| state.pauses[id].stop_hold).unwrap());
                assert_eq!(user_input_repository().unwrap().pause_state(id).unwrap().unwrap().reason, "interrupted");
                CLEANUP_TEST_STAGE.store(1, SeqCst);
                Ok(Some("reviewed-turn".into()))
            },
            load_runtime_status: cleanup_test_status, mutate_session: cleanup_test_offline,
            flush_user_input_queue: |_, _, _| Ok(0),
            ..crate::cli_app::management_context::management_request_context()
        };
        let path = "/v2/sessions/archive-batch/account-cleanup";
        let query = format!("?profileId={}", old.id);
        let execute = |request_id, preview: &Value, context| request_account_lifecycle(path, "", Some(&json!({
            "action":"execute","requestId":request_id,"profileId":old.id,
            "planToken":preview["planToken"],"confirmation":preview["confirmation"],
        })), context);
        let release_step = |receipt: &Value| {
            receipt["steps"].as_array().unwrap().iter()
                .find(|step| step["action"] == "releaseTemporaryPauses").unwrap().clone()
        };

        let failing = cutex::management::server::ManagementRequestContext {
            interrupt_active_turn: |_, _, _, _| {
                CLEANUP_TEST_STAGE.store(2, SeqCst);
                Ok(Some("reviewed-turn".into()))
            },
            ..context
        };
        CLEANUP_TEST_STAGE.store(0, SeqCst);
        let (status, preview) = request_account_lifecycle(path, &query, None, failing);
        assert_eq!(status, 200, "{preview}");
        let (status, receipt) = execute("cleanup-kept-failed", &preview, failing);
        assert_eq!(status, 409, "{receipt}");
        assert_eq!(receipt["error"]["code"], "runtime_stop_failed");
        assert_eq!(release_step(&receipt)["delegationDeliveryResumed"], true);
        assert_eq!(release_step(&receipt)["inputQueueResumed"], true, "{receipt}");
        assert_eq!(release_step(&receipt)["errorCode"], Value::Null, "{receipt}");
        assert!(ask_pause().is_none());
        assert!(input_pause().is_none());

        cutex::asks::control::owner_pause_in_store(&asks, id, chrono::Utc::now()).unwrap();
        queue.pause(id, "manual", None).unwrap();
        let original_input_pause = input_pause();
        let cancelling = cutex::management::server::ManagementRequestContext {
            interrupt_active_turn: |_, _, _, _| {
                CLEANUP_TEST_STAGE.store(1, SeqCst);
                let (status, response) = request_account_lifecycle("/v2/sessions/archive-batch/account-cleanup", "",
                    Some(&json!({"action":"cancel","requestId":"cleanup-kept-cancelled"})),
                    crate::cli_app::management_context::management_request_context());
                assert_eq!(status, 202, "{response}");
                Ok(Some("reviewed-turn".into()))
            },
            ..context
        };
        CLEANUP_TEST_STAGE.store(0, SeqCst);
        let (_, preview) = request_account_lifecycle(path, &query, None, cancelling);
        let (status, receipt) = execute("cleanup-kept-cancelled", &preview, cancelling);
        assert_eq!(status, 200, "{receipt}");
        assert_eq!(receipt["status"], "cancelled");
        assert_eq!(release_step(&receipt)["delegationDeliveryResumed"], false);
        assert_eq!(release_step(&receipt)["inputQueueResumed"], false);
        assert_eq!(release_step(&receipt)["errorCode"], Value::Null, "{receipt}");
        let pause = ask_pause().unwrap();
        assert_eq!(pause.origin.as_deref(), Some("ownerPause"));
        assert!(!pause.stop_hold);
        assert_eq!(input_pause(), original_input_pause);
        asks.with_state(|state| cutex::asks::control::owner_resume(state, id, "resumed", chrono::Utc::now())).unwrap();
        queue.resume(id).unwrap();

        CLEANUP_TEST_STAGE.store(0, SeqCst);
        let (status, preview) = request_account_lifecycle(path, &query, None, context);
        assert_eq!(status, 200, "{preview}");
        let member = &preview["plan"]["members"][0];
        assert_eq!(member["configured"], false);
        assert_eq!(member["launched"], true);
        assert_eq!(member["actions"], json!(["interruptTurn","takeOffline"]));
        assert_eq!(preview["plan"]["delegations"], json!([]));
        let (status, receipt) = execute("cleanup-reconfigured", &preview, context);
        assert_eq!(status, 200, "{receipt}");
        assert!(receipt["steps"].as_array().unwrap().iter().all(|step| step["action"] != "archive"));
        let steps = receipt["steps"].as_array().unwrap();
        assert_eq!(steps[steps.len()-2]["action"], "deleteAccount", "{receipt}");
        assert_eq!(steps.last().unwrap(), &release_step(&receipt), "{receipt}");
        assert_eq!(release_step(&receipt)["delegationDeliveryResumed"], true);
        assert_eq!(release_step(&receipt)["inputQueueResumed"], true, "{receipt}");
        assert_eq!(release_step(&receipt)["errorCode"], Value::Null, "{receipt}");
        assert!(ask_pause().is_none());
        assert!(input_pause().is_none());
        assert_eq!(queue.list(id).unwrap().1.len(), 1);
        let row = store::shared_session_row(id).unwrap().unwrap();
        assert!(!row.is_retired());
        assert_eq!(row.profile.as_deref(), Some(new.name.as_str()));
        assert!(row.app_server_runtime.is_none());
        assert!(!asks.readonly_history_snapshot().unwrap().asks[&ask_id].execution.is_terminal());
        assert!(cutex::profiles::store::account_by_id(&old.id).unwrap().is_none());
    }

    #[test]
    fn account_cleanup_preview_survives_an_unwritable_review() {
        use cutex::profiles::lifecycle::{create_profile, NewProfile, NewProfileKind};

        let _home = crate::cli_app::test_home::IsolatedTestHome::new("account-cleanup-review-unavailable").unwrap();
        let account = create_profile(&NewProfile { name:"cleanup-review-unavailable".into(), kind:NewProfileKind::Claude,
            preset:None,base_url:None,model:None,api_key:None }).unwrap();
        let progress = cutex::config::paths::config_dir().unwrap().join("runtime/management-v2/account-cleanup-progress");
        std::fs::create_dir_all(&progress).unwrap();
        std::fs::write(progress.join("reviews"), b"blocks the review directory").unwrap();
        let (status, preview) = request_account_lifecycle("/v2/sessions/archive-batch/account-cleanup",
            &format!("?profileId={}", account.id), None, crate::cli_app::management_context::management_request_context());
        assert_eq!(status, 200, "{preview}");
        assert!(preview["plan"].is_object(), "{preview}");
        assert_eq!(preview["ready"], false);
        assert_eq!(preview["planToken"], Value::Null);
        assert_eq!(preview["previewError"]["code"], "account_cleanup_review_unavailable");
        assert_eq!(preview["previewError"]["retryable"], true);
    }

    #[test]
    fn account_batch_archives_empty_agents_and_undoes_only_its_receipt() {
        use cutex::profiles::lifecycle::{create_profile, NewProfile, NewProfileKind};
        use cutex::session::{model::CutexSessionStore, store};

        let home = crate::cli_app::test_home::IsolatedTestHome::new("account-batch-undo").unwrap();
        let target = create_profile(&NewProfile {
            name: "archive-undo-target".into(), kind: NewProfileKind::Claude,
            preset: None, base_url: None, model: None, api_key: None,
        }).unwrap();
        let mut config = cutex::config::store::load_codez_config();
        config.archive_delete_empty = true;
        cutex::config::store::save_codez_config(&config).unwrap();
        let make = |id: &str, profile: Option<String>| {
            let mut row = CutexSessionRecord::new(id.into(), None,
                cutex::platform::host::current_host_name(), home.root().display().to_string(), profile).unwrap();
            row.registration_class = cutex::agent_bus::model::AgentRegistrationClass::Persistent;
            row.agent_enabled = true;
            row
        };
        let one = make("cutex.account-empty", Some(target.name.clone()));
        let mut starting = make("cutex.account-starting", Some(target.name.clone()));
        starting.pending_launch_id = Some("fixture-pending-launch".into());
        let unrelated = make("cutex.account-unrelated", None);
        let mut sessions = CutexSessionStore::default();
        for row in [&one, &starting, &unrelated] {
            sessions.sessions.insert(row.cutex_session_id.clone(), row.clone());
        }
        store::save_cutex_session_store(&sessions).unwrap();

        let profile_query = format!("?profileId={}", target.id);
        let (status, preview) = request_account_batch(&profile_query, None);
        assert_eq!(status, 200, "{preview}");
        assert_eq!(preview["items"].as_array().unwrap().len(), 2, "{preview}");
        let items: Vec<_> = [&one, &starting, &unrelated].into_iter().map(|row| json!({
            "sessionId":row.cutex_session_id, "expectedRevision":row.durable_revision(),
        })).collect();
        let archive = json!({"profileId":target.id,"requestId":"batch-archive-fixture","action":"archive","items":items});
        let (status, receipt) = request_account_batch("", Some(&archive));
        assert_eq!(status, 200, "{receipt}");
        assert_eq!(receipt["items"][0]["result"]["lifecycle"], "retired", "{receipt}");
        assert_eq!(receipt["items"][0]["result"]["priorState"]["revision"], one.durable_revision());
        assert_eq!(receipt["items"][1]["error"]["code"], "runtime_starting");
        assert_eq!(receipt["items"][2]["error"]["code"], "archive_profile_scope_changed");
        assert_eq!(request_account_batch("?requestId=batch-archive-fixture", None), (200, receipt));
        assert!(store::load_cutex_session_store().unwrap().sessions[&one.cutex_session_id].is_retired());

        let undo = json!({"profileId":target.id,"requestId":"batch-undo-fixture","action":"undoArchive","archiveRequestId":"batch-archive-fixture"});
        let (status, undone) = request_account_batch("", Some(&undo));
        assert_eq!(status, 200, "{undone}");
        assert_eq!(undone["items"].as_array().unwrap().len(), 1, "{undone}");
        assert_eq!(undone["items"][0]["result"]["lifecycle"], "active", "{undone}");
        assert_eq!(request_account_batch("", Some(&undo)), (200, undone));

        let delete_request = |id: &str, preview: &Value| {
            let items: Vec<_> = preview["items"].as_array().unwrap().iter().map(|row| json!({
                "sessionId":row["sessionId"], "expectedRevision":row["revision"],
            })).collect();
            json!({"profileId":target.id,"requestId":id,"action":"delete","page":0,
                "deletePlanId":preview["deletePlanId"],"deletePlanToken":preview["deletePlanToken"],
                "confirmation":"DELETE ACCOUNT AND AGENTS","items":items})
        };
        let (_, preview) = request_account_batch(&profile_query, None);
        let request = delete_request("batch-delete-partial", &preview);
        let (status, partial) = request_account_batch("", Some(&request));
        assert_eq!(status, 200, "{partial}");
        assert_eq!(partial["items"][0]["result"]["deleted"], true, "{partial}");
        assert_eq!(partial["items"][1]["error"]["code"], "runtime_starting", "{partial}");
        assert_eq!(partial["profileDelete"]["error"]["code"], "archive_profile_cleanup_incomplete");
        assert!(cutex::profiles::store::account_by_id(&target.id).unwrap().is_some());
        assert_eq!(request_account_batch("", Some(&request)), (200, partial));

        let before = store::load_cutex_session_store().unwrap();
        let mut after = before.clone();
        after.sessions.get_mut(&starting.cutex_session_id).unwrap().pending_launch_id = None;
        store::save_cutex_session_record(&before, &after, &starting.cutex_session_id).unwrap();
        let (_, preview) = request_account_batch(&profile_query, None);
        let request = delete_request("batch-delete-complete", &preview);
        let (status, deleted) = request_account_batch("", Some(&request));
        assert_eq!(status, 200, "{deleted}");
        assert_eq!(deleted["profileDelete"]["result"]["deleted"]["id"], target.id, "{deleted}");
        assert_eq!(request_account_batch("?requestId=batch-delete-complete", None), (200, deleted));
        assert!(store::load_cutex_session_store().unwrap().sessions.contains_key(&unrelated.cutex_session_id));
    }

    #[test]
    fn account_batch_preserves_legacy_member_of_reused_name_when_backup_fails() {
        use cutex::profiles::lifecycle::{ArchivedReferences, DELETED_PROFILES_DIR, NewProfile, NewProfileKind, create_profile, delete_profile_reviewed};
        use cutex::session::{model::{CutexSessionArchiveState, CutexSessionStore}, store};

        let home = crate::cli_app::test_home::IsolatedTestHome::new("account-batch-reused-name").unwrap();
        let create = || create_profile(&NewProfile {
            name: "account-reused-while-backup-fails".into(), kind: NewProfileKind::Claude,
            preset: None, base_url: None, model: None, api_key: None,
        }).unwrap();
        let original = create();
        let id = "cutex.legacy-account-member";
        let mut row = CutexSessionRecord::new(id.into(), None,
            cutex::platform::host::current_host_name(), home.root().display().to_string(), Some(original.name.clone())).unwrap();
        row.registration_class = cutex::agent_bus::model::AgentRegistrationClass::Persistent;
        row.agent_enabled = true;
        row.archive_state = CutexSessionArchiveState::Retired;
        row.retired_at = Some("2026-11-01T00:00:00Z".into());
        row.app_server_runtime = Some(serde_json::from_value(json!({
            "transport":"loopback_web_socket","endpoint":"ws://127.0.0.1:1","pid":1,
            "runtime_dir":home.root(),"launched_profile":original.name,"diagnostic_journal_path":home.root().join("journal"),
            "schema_version":"fixture","schema_sha256":"fixture","started_at":"2026-10-07T00:00:00Z"
        })).unwrap());
        let mut sessions = CutexSessionStore::default();
        sessions.sessions.insert(id.into(), row);
        store::save_cutex_session_store(&sessions).unwrap();
        let blocked_backup = cutex::config::paths::config_dir().unwrap().join(DELETED_PROFILES_DIR);
        std::fs::write(blocked_backup, "test backup blocker").unwrap();
        let outcome = delete_profile_reviewed(&original.id, &original.id, ArchivedReferences::Detach).unwrap();
        assert!(outcome.backup_error.is_some());
        let replacement = create();
        let saved = store::shared_session_row(id).unwrap().unwrap();
        let query = format!("?profileId={}", replacement.id);
        let (status, preview) = request_account_batch(&query, None);
        assert_eq!(status, 200, "{preview}");
        assert_eq!(preview["items"][0]["sessionId"], id, "{preview}");
        assert_eq!(preview["items"][0]["deleteBlocker"], "profile_identity_ambiguous");
        let request = json!({"profileId":replacement.id,"requestId":"account-ambiguous-fixture","action":"delete","page":0,
            "deletePlanId":preview["deletePlanId"],"deletePlanToken":preview["deletePlanToken"],
            "confirmation":"DELETE ACCOUNT AND AGENTS","items":[{"sessionId":id,"expectedRevision":saved.durable_revision()}]});
        let (status, receipt) = request_account_batch("", Some(&request));
        assert_eq!(status, 200, "{receipt}");
        assert_eq!(receipt["items"][0]["status"], 409, "{receipt}");
        assert_eq!(receipt["items"][0]["error"]["code"], "profile_identity_ambiguous");
        assert_eq!(receipt["profileDelete"]["error"]["code"], "archive_profile_cleanup_incomplete");
        assert_eq!(store::shared_session_row(id).unwrap().unwrap(), saved);
        assert!(cutex::profiles::store::account_by_id(&replacement.id).unwrap().is_some());
    }

    #[test]
    fn delete_waits_for_short_personal_assistant_store_contention() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("pa-delete-busy").unwrap();
        let target = CutexSessionRecord::new("cutex.pa-delete-busy".into(), None,
            cutex::platform::host::current_host_name(), test.root().display().to_string(), None).unwrap();
        let mut sessions = cutex::session::model::CutexSessionStore::default();
        sessions.sessions.insert(target.cutex_session_id.clone(), target.clone());
        cutex::session::store::save_cutex_session_store(&sessions).unwrap();
        let pa_root = cutex::personal_assistants::Store::default_root().unwrap();
        std::fs::create_dir_all(&pa_root).unwrap();
        let writer = rusqlite::Connection::open(pa_root.join("assistants-v1.sqlite3")).unwrap();
        writer.execute_batch("CREATE TABLE pa_assistants (session TEXT PRIMARY KEY)").unwrap();
        let request = SessionDeleteRequest { expected_revision: Some(target.durable_revision() + 1), only_if_empty: false, project_recovery: None };
        assert_eq!(delete_for_management(&target.cutex_session_id, &request).unwrap_err().code, "revision_conflict");

        writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
        let (started, begin) = std::sync::mpsc::channel();
        let release = std::thread::spawn(move || {
            begin.recv().unwrap();
            std::thread::sleep(Duration::from_millis(120));
            writer.execute_batch("COMMIT").unwrap();
        });
        started.send(()).unwrap();
        let error = delete_for_management(&target.cutex_session_id, &request).unwrap_err();
        release.join().unwrap();
        assert_eq!(error.code, "revision_conflict", "the short lock should clear before the next guard: {error:?}");
    }

    const ORIGINAL: &str = "018a0000-0000-7000-8000-00000000000a";
    const FORK: &str = "018a0000-0000-7000-8000-00000000000b";
    const FORK_OF_FORK: &str = "018a0000-0000-7000-8000-00000000000c";
    const IN_HOME_FORK: &str = "018a0000-0000-7000-8000-00000000000d";

    /// Native `thread/delete` over rollout files: refuses a thread another
    /// rollout's `history_base` names, like the native reference index.
    struct FakeNative {
        home: PathBuf,
        deleted: Vec<String>,
    }

    impl CatalogEndpoint for FakeNative {
        fn request(&mut self, method: &str, params: Value) -> Result<Value, CatalogError> {
            assert_eq!(method, "thread/delete");
            let thread = params["threadId"].as_str().unwrap().to_string();
            let rpc = |message: String| CatalogError::Rpc {
                method: method.into(),
                error: cutex::app_server::protocol::RpcError { code: -32600, message, data: None },
            };
            let Ok(rollout) = cutex::launch::native_history::current(&self.home, &thread) else {
                return Err(rpc(format!("thread not found: {thread}")));
            };
            let referenced = walk(&self.home.join("sessions")).iter().any(|other| {
                cutex::launch::native_history::metadata(other)
                    .is_ok_and(|meta| meta["history_base"]["thread_id"] == thread.as_str())
            });
            if referenced {
                return Err(rpc(format!(
                    "invalid thread-store request: cannot delete thread {thread}: forked history still references it"
                )));
            }
            std::fs::remove_file(rollout).unwrap();
            self.deleted.push(thread);
            Ok(json!({}))
        }

        fn notify(&mut self, _: &str, _: Option<Value>) -> Result<(), CatalogError> {
            Ok(())
        }
    }

    fn walk(dir: &Path) -> Vec<PathBuf> {
        let mut found = Vec::new();
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            if entry.path().is_dir() {
                found.extend(walk(&entry.path()));
            } else {
                found.push(entry.path());
            }
        }
        found
    }

    /// A rollout of `id` in `home`, inheriting from `base` when given.
    fn rollout(home: &Path, id: &str, base: Option<&str>) {
        let dir = home.join("sessions/2026/10/16");
        std::fs::create_dir_all(&dir).unwrap();
        let mut meta = json!({ "id": id, "cwd": "/work" });
        if let Some(base) = base {
            meta["history_base"] = json!({ "thread_id": base, "end_byte_offset": 10 });
        }
        let line = json!({ "timestamp": "t", "type": "session_meta", "payload": meta });
        std::fs::write(dir.join(format!("rollout-2026-10-16T00-00-00-{id}.jsonl")), format!("{line}\n")).unwrap();
    }

    /// `runtime/light/agents/<id>/adoption.json` of a fork adopted from `history_home`.
    fn adopted_fork(id: &str, history_home: &Path) -> PathBuf {
        let home = cutex::config::paths::runtime_dir().unwrap().join("light/agents").join(id);
        std::fs::create_dir_all(home.join("sessions")).unwrap();
        let provenance = json!({ "native_id": id, "source_history": "/elsewhere", "sha256": "00", "history_home": history_home });
        std::fs::write(home.join("adoption.json"), provenance.to_string()).unwrap();
        home
    }

    fn shared_home(test: &crate::cli_app::test_home::IsolatedTestHome) -> PathBuf {
        let home = test.root().join("shared-native-home");
        std::fs::create_dir_all(home.join("sessions")).unwrap();
        home
    }

    /// Owner's sequence: fork an agent (the fork is adopted into its own home,
    /// native leaves a copy in the source's home), delete the fork, then delete
    /// the original. The left-behind copy is no dependant: the delete goes on.
    #[test]
    fn deleting_the_original_after_its_fork_releases_the_left_behind_copy() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-fork-copy").unwrap();
        let source = shared_home(&test);
        rollout(&source, ORIGINAL, None);
        rollout(&source, FORK, Some(ORIGINAL));
        let fork_home = adopted_fork(FORK, &source);
        // The fork's own copy was already deleted with the fork.
        assert!(walk(&fork_home.join("sessions")).is_empty());

        let recovery = test.root().join("recovery");
        std::fs::create_dir_all(&recovery).unwrap();
        let mut native = FakeNative { home: source.clone(), deleted: Vec::new() };
        let outcome = delete_thread(&mut native, &source, ORIGINAL, &recovery).unwrap();
        assert!(matches!(outcome, NativeOutcome::Deleted));
        assert_eq!(native.deleted, vec![FORK.to_string(), ORIGINAL.to_string()]);
        assert_eq!(walk(&recovery.join("fork-copies")).len(), 1, "the copy is backed up first");
        assert!(walk(&source.join("sessions")).is_empty());
    }

    /// Reverse order: the original is deleted while its fork lives on in its
    /// own home (it holds its own copy of the inherited history).
    #[test]
    fn deleting_the_original_while_its_adopted_fork_lives_keeps_the_fork() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-fork-live").unwrap();
        let source = shared_home(&test);
        rollout(&source, ORIGINAL, None);
        rollout(&source, FORK, Some(ORIGINAL));
        let fork_home = adopted_fork(FORK, &source);
        rollout(&fork_home, ORIGINAL, None);
        rollout(&fork_home, FORK, Some(ORIGINAL));

        let mut native = FakeNative { home: source.clone(), deleted: Vec::new() };
        let outcome = delete_thread(&mut native, &source, ORIGINAL, &test.root().join("recovery")).unwrap();
        assert!(matches!(outcome, NativeOutcome::Deleted));
        assert_eq!(walk(&fork_home.join("sessions")).len(), 2, "the fork's own home is untouched");
        // Then the fork itself, in its own home.
        let mut native = FakeNative { home: fork_home.clone(), deleted: Vec::new() };
        assert!(matches!(
            delete_thread(&mut native, &fork_home, FORK, &test.root().join("recovery-2")).unwrap(),
            NativeOutcome::Deleted
        ));
    }

    /// A fork of a fork is made in the first fork's home: deleting the first
    /// fork releases the copy its own fork left there, also when that copy is
    /// in turn inherited by another left-behind copy.
    #[test]
    fn fork_of_a_fork_copies_are_released_in_dependency_order() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-fork-chain").unwrap();
        let fork_home = adopted_fork(FORK, &test.root().join("unused"));
        rollout(&fork_home, ORIGINAL, None);
        rollout(&fork_home, FORK, Some(ORIGINAL));
        rollout(&fork_home, FORK_OF_FORK, Some(FORK));
        rollout(&fork_home, IN_HOME_FORK, Some(FORK_OF_FORK));
        adopted_fork(FORK_OF_FORK, &fork_home);
        adopted_fork(IN_HOME_FORK, &fork_home);

        let mut native = FakeNative { home: fork_home.clone(), deleted: Vec::new() };
        let outcome = delete_thread(&mut native, &fork_home, FORK, &test.root().join("recovery")).unwrap();
        assert!(matches!(outcome, NativeOutcome::Deleted));
        assert_eq!(native.deleted, vec![IN_HOME_FORK.to_string(), FORK_OF_FORK.to_string(), FORK.to_string()]);
    }

    /// A fork that still lives on this home's history (no home of its own) is
    /// a real dependant: the refusal stays, with fork wording.
    #[test]
    fn a_fork_living_on_the_same_home_still_blocks_the_delete() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-fork-inhome").unwrap();
        let source = shared_home(&test);
        rollout(&source, ORIGINAL, None);
        rollout(&source, FORK, Some(ORIGINAL));
        adopted_fork(FORK, &source);
        rollout(&source, IN_HOME_FORK, Some(ORIGINAL));
        // Adopted from another home: not a copy left in this one.
        adopted_fork(FORK_OF_FORK, &test.root().join("other-home"));
        rollout(&source, FORK_OF_FORK, Some(ORIGINAL));

        let mut native = FakeNative { home: source.clone(), deleted: Vec::new() };
        let refusal = delete_thread(&mut native, &source, ORIGINAL, &test.root().join("recovery"))
            .err()
            .unwrap();
        assert_eq!(refusal.code, "session_referenced");
        assert_eq!(refusal.details["nativeForkReferences"], true);
        assert!(refusal.message.contains("fork"), "{}", refusal.message);
        assert_eq!(native.deleted, vec![FORK.to_string()], "only the left-behind copy went");
        assert_eq!(walk(&source.join("sessions")).len(), 3);
    }

    #[test]
    fn a_left_behind_copy_needs_matching_provenance() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-fork-provenance").unwrap();
        let source = shared_home(&test);
        rollout(&source, FORK, None);
        let agents = cutex::config::paths::runtime_dir().unwrap().join("light/agents");
        let canonical = source.canonicalize().unwrap();
        let store = cutex::session::model::CutexSessionStore::default();
        assert_eq!(fork_leftover_copy(&agents, &canonical, &store, FORK), None, "no adoption record");
        adopted_fork(FORK, &test.root().join("other-home"));
        std::fs::create_dir_all(test.root().join("other-home")).unwrap();
        assert_eq!(fork_leftover_copy(&agents, &canonical, &store, FORK), None, "adopted from another home");
        adopted_fork(FORK, &source);
        assert!(fork_leftover_copy(&agents, &canonical, &store, FORK).is_some());
        std::fs::write(
            agents.join(FORK).join("adoption.json"),
            json!({ "native_id": ORIGINAL, "history_home": source }).to_string(),
        )
        .unwrap();
        assert_eq!(fork_leftover_copy(&agents, &canonical, &store, FORK), None, "provenance of another thread");
    }

    fn rpc(message: &str) -> CatalogError {
        CatalogError::Rpc {
            method: "thread/delete".into(),
            error: cutex::app_server::protocol::RpcError {
                code: -32600,
                message: message.into(),
                data: None,
            },
        }
    }

    /// An old "local"-scope explicit-launch session like the two on host-a:
    /// adopted with `session_only` (local-only, not an Agent, no formal
    /// name), contract version 4, its own native home under
    /// `runtime/light/agents/<native id>`, pinned to the r177 bundle manifest.
    fn local_explicit_launch(native: &str, manifest: &Path) -> CutexSessionRecord {
        let home = cutex::config::paths::runtime_dir().unwrap().join("light/agents").join(native);
        std::fs::create_dir_all(home.join("sessions")).unwrap();
        rollout(&home, native, None);
        let mut record = CutexSessionRecord::new_at(
            format!("cutex.{native}"),
            Some(native.into()),
            cutex::platform::host::current_host_name(),
            home.to_string_lossy().into_owned(),
            Some("orchid".into()),
            "2026-09-20T00:00:00Z".into(),
        )
        .unwrap();
        record.display_name_hint = Some(format!("chat {native}"));
        record.agent_enabled = false;
        record.registration_class = cutex::agent_bus::model::AgentRegistrationClass::LocalOnly;
        record.explicit_launch = Some(cutex::agent_management::ExplicitLaunchContract {
            version: 4,
            migration_action_id: None,
            native_id: native.into(),
            native_home: home.canonicalize().unwrap(),
            bundle_manifest: manifest.to_path_buf(),
            bundle_sha256: cutex::agent_management::file_sha256(manifest).unwrap(),
        });
        record
    }

    #[test]
    fn project_service_cleanup_failure_keeps_session_retryable_after_native_delete() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-service-retry").unwrap();
        let manifest = test.root().join("bundle.json");
        std::fs::write(&manifest, "{}").unwrap();
        let target = local_explicit_launch(ORIGINAL, &manifest.canonicalize().unwrap());
        let mut sessions = cutex::session::model::CutexSessionStore::default();
        sessions.sessions.insert(target.cutex_session_id.clone(), target.clone());
        cutex::session::store::save_cutex_session_store(&sessions).unwrap();
        let services = cutex::services::store::ServiceStore::open_default().unwrap();
        services.mutate(|registry| {
            let service = serde_json::from_value(json!({
                "slug": "board", "displayName": "Board", "host": services.host(), "port": 1,
                "runtime": "external", "lifetime": "persistent", "ownerScope": "project",
                "projectId": "proj", "ownerCutexSessionId": target.cutex_session_id,
                "createdAt": "2026-10-28T00:00:00Z", "updatedAt": "2026-10-28T00:00:00Z"
            })).unwrap();
            registry.services.insert("board".into(), service);
            Ok(())
        }).unwrap();
        assert!(references(&target.cutex_session_id).unwrap().is_null());
        // Session services still block deletion, including alongside project services.
        services.mutate(|registry| {
            let mut personal = registry.services["board"].clone();
            personal.slug = "personal".into();
            personal.owner_scope = cutex::services::store::ServiceOwnerScope::Session;
            registry.services.insert("personal".into(), personal);
            Ok(())
        }).unwrap();
        let request = SessionDeleteRequest {
            expected_revision: Some(target.durable_revision()), only_if_empty: false, project_recovery: None,
        };
        assert_eq!(delete_for_management(&target.cutex_session_id, &request).unwrap_err().code, "session_referenced");
        services.remove("personal", &cutex::services::store::Caller::Owner).unwrap();

        // Exercise the actual post-native stage, then simulate registry I/O failure.
        let directory = recovery_directory(&target.cutex_session_id).unwrap();
        assert!(matches!(delete_native(&target, &directory).unwrap(), NativeOutcome::Moved));
        let mut receipt = json!({"cutexSessionId": target.cutex_session_id, "status": "native_deleted"});
        let receipt_path = directory.join("receipt.json");
        let registry_bytes = std::fs::read(services.registry_path()).unwrap();
        std::fs::write(services.registry_path(), "not json").unwrap();
        let failure = clear_project_service_registrant(&target.cutex_session_id, &receipt_path, &mut receipt).unwrap_err();
        assert!(failure.retryable);
        assert_eq!(failure.details["nativeDeleted"], true);
        assert!(cutex::session::store::load_cutex_session_store().unwrap().sessions.contains_key(&target.cutex_session_id));
        let saved: Value = serde_json::from_slice(&std::fs::read(&receipt_path).unwrap()).unwrap();
        assert_eq!(saved["status"], "service_cleanup_pending");
        std::fs::write(services.registry_path(), registry_bytes).unwrap();

        // Retry through the public deletion path: missing native storage is OK.
        let result = delete_for_management(&target.cutex_session_id, &request).unwrap();
        assert_eq!(result["deleted"], true);
        let board = services.get("board").unwrap();
        assert_eq!(board.owner_cutex_session_id, None);
        assert_eq!(board.owner_scope, cutex::services::store::ServiceOwnerScope::Project);
        assert_eq!(board.project_id.as_deref(), Some("proj"));
        assert!(!cutex::session::store::load_cutex_session_store().unwrap().sessions.contains_key(&target.cutex_session_id));
        let backup = PathBuf::from(result["backupPath"].as_str().unwrap());
        let completed: Value = serde_json::from_slice(&std::fs::read(backup.join("receipt.json")).unwrap()).unwrap();
        assert_eq!(completed["status"], "complete");
    }

    #[test]
    fn local_explicit_launch_session_with_an_unstartable_old_bundle_is_deleted_by_storage_move() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-local-r177").unwrap();
        let bundles = test.root().join("releases/r177");
        std::fs::create_dir_all(&bundles).unwrap();
        // The r177 manifest is still there but its natives are not (pruned
        // releases): the pinned native cannot start.
        let manifest = bundles.join("bundle-r177.json");
        std::fs::write(&manifest, r#"{"version":4,"natives":"pruned"}"#).unwrap();
        let manifest = manifest.canonicalize().unwrap();
        let target = local_explicit_launch(ORIGINAL, &manifest);
        let other = local_explicit_launch(FORK, &manifest);
        assert!(target.is_owned_session(), "the host-a shape is a local owned session");
        let mut store = cutex::session::model::CutexSessionStore::default();
        for record in [&target, &other] {
            store.sessions.insert(record.cutex_session_id.clone(), record.clone());
        }
        cutex::session::store::save_cutex_session_store(&store).unwrap();
        let target_home = target.explicit_launch.as_ref().unwrap().native_home.clone();
        let other_home = other.explicit_launch.as_ref().unwrap().native_home.clone();

        let receipt = delete_for_management(
            &target.cutex_session_id,
            &SessionDeleteRequest { expected_revision: Some(target.durable_revision()), only_if_empty: false, project_recovery: None },
        )
        .unwrap();
        assert_eq!(receipt["deleted"], true);
        assert_eq!(receipt["nativeDelete"], "storageMove");
        assert_eq!(receipt["threadId"], ORIGINAL);
        let backup = PathBuf::from(receipt["backupPath"].as_str().unwrap());
        assert!(backup.starts_with(cutex::config::paths::runtime_dir().unwrap().join("session-deletes")));
        let saved: Value = serde_json::from_slice(&std::fs::read(backup.join("record.json")).unwrap()).unwrap();
        assert_eq!(saved["cutex_session_id"], target.cutex_session_id.as_str());
        assert_eq!(walk(&backup.join("rollouts")).len(), 1, "rollout copied before anything moved");
        assert_eq!(walk(&backup.join("moved")).len(), 1, "rollout moved aside");
        assert!(walk(&target_home.join("sessions")).is_empty());
        let receipt_file: Value = serde_json::from_slice(&std::fs::read(backup.join("receipt.json")).unwrap()).unwrap();
        assert_eq!(receipt_file["status"], "complete");

        let after = cutex::session::store::load_cutex_session_store().unwrap();
        assert!(!after.sessions.contains_key(&target.cutex_session_id));
        assert_eq!(after.sessions.get(&other.cutex_session_id), Some(&other), "the other session is untouched");
        assert_eq!(walk(&other_home.join("sessions")).len(), 1);
        assert!(manifest.is_file(), "the pinned bundle is not touched");
    }

    #[test]
    fn local_explicit_launch_session_whose_bundle_is_gone_is_deleted_too() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-local-gone").unwrap();
        let manifest = test.root().join("bundle-r177.json");
        std::fs::write(&manifest, "{}").unwrap();
        let manifest = manifest.canonicalize().unwrap();
        let target = local_explicit_launch(ORIGINAL, &manifest);
        std::fs::remove_file(&manifest).unwrap();
        let mut store = cutex::session::model::CutexSessionStore::default();
        store.sessions.insert(target.cutex_session_id.clone(), target.clone());
        cutex::session::store::save_cutex_session_store(&store).unwrap();
        let receipt = delete_for_management(
            &target.cutex_session_id,
            &SessionDeleteRequest { expected_revision: None, only_if_empty: false, project_recovery: None },
        )
        .unwrap();
        assert_eq!(receipt["nativeDelete"], "storageMove");
        assert!(cutex::session::store::load_cutex_session_store().unwrap().sessions.is_empty());
    }

    /// r271 (051 §2 decision A): delete holds the session lane, so with the
    /// host fence busy its launch-claim check answers hostBusy at once and
    /// deletes nothing. The lane-free sweep clears the dead claim once the
    /// fence is free, and the retried delete succeeds.
    #[test]
    fn busy_fence_delete_is_host_busy_then_the_sweep_clears_the_dead_claim() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-claim-busy").unwrap();
        let manifest = test.root().join("bundle-r177.json");
        std::fs::write(&manifest, "{}").unwrap();
        let manifest = manifest.canonicalize().unwrap();
        let mut target = local_explicit_launch(ORIGINAL, &manifest);
        target.app_server_launch_claim_id = Some("claim-of-a-crashed-launch".into());
        let key = target.cutex_session_id.clone();
        let mut store = cutex::session::model::CutexSessionStore::default();
        store.sessions.insert(key.clone(), target);
        cutex::session::store::save_cutex_session_store(&store).unwrap();
        let request = SessionDeleteRequest { expected_revision: None, only_if_empty: false, project_recovery: None };
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            cutex::asks::pause_admission::acquire_worker_fence().unwrap();
            held_tx.send(()).unwrap();
            let _ = release_rx.recv();
            cutex::asks::pause_admission::release_worker_fence();
        });
        held_rx.recv().unwrap();
        let started = std::time::Instant::now();
        let error = delete_for_management(&key, &request).unwrap_err();
        assert!(started.elapsed() < std::time::Duration::from_secs(2), "{:?}", started.elapsed());
        assert_eq!((error.code.as_str(), error.retryable), ("admission_busy", true), "{error:?}");
        assert_eq!(error.details["reason"], "hostBusy");
        let kept = cutex::session::store::load_cutex_session_store().unwrap();
        assert!(kept.sessions[&key].app_server_launch_claim_id.is_some(), "no half delete");
        assert!(super::super::owner_admission::launch_claim_sweep_pending(&key));
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        let swept = std::time::Instant::now();
        super::super::owner_admission::sweep_launch_claims_once();
        assert!(swept.elapsed() < std::time::Duration::from_secs(5));
        assert!(!super::super::owner_admission::launch_claim_sweep_pending(&key));
        let cleared = cutex::session::store::load_cutex_session_store().unwrap();
        assert!(cleared.sessions[&key].app_server_launch_claim_id.is_none(), "dead claim cleared lane-free");
        let receipt = delete_for_management(&key, &request).unwrap();
        assert_eq!(receipt["nativeDelete"], "storageMove");
        assert!(cutex::session::store::load_cutex_session_store().unwrap().sessions.is_empty());
        assert!(!cutex::agent_management::pending_forget::contains(&key), "roster cleanup finished");
    }

    /// audit3 P2-2: the full flow for a launch whose readiness failed while
    /// its child still runs (simulated owner probe and stop; nothing is
    /// terminated; the successful stop is the real native stop of an
    /// occurrence from before this boot). A lane-holding delete answers hostBusy and queues the
    /// sweep; the sweep's stop fails; every later entry (delete, archive,
    /// start) reports runtime_stop_failed with the reason and queues the
    /// sweep again; once the stop works the sweep clears the launch and the
    /// retried delete succeeds.
    #[test]
    fn wedged_launch_delete_is_busy_then_stop_failures_are_visible_then_the_sweep_heals() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-wedged-stop").unwrap();
        let manifest = test.root().join("bundle-wedged.json");
        std::fs::write(&manifest, "{}").unwrap();
        let manifest = manifest.canonicalize().unwrap();
        let mut target = local_explicit_launch(ORIGINAL, &manifest);
        let key = target.cutex_session_id.clone();
        let binding: cutex::session::model::CutexAppServerRuntimeBinding = serde_json::from_value(json!({
            "transport":"unix_socket","endpoint":"unix:///private/native.sock","pid":4242,
            "runtime_dir":"/private/runtime","diagnostic_journal_path":"/private/journal",
            "schema_version":"stock","schema_sha256":"e".repeat(64),
            // Before this boot: the real native stop proves it gone and never
            // signals anything (no process is terminated by this test).
            "started_at":"2000-01-01T00:00:00Z"
        }))
        .unwrap();
        target.app_server_launch_claim_id = Some("claim-wedged".into());
        target.app_server_runtime = Some(binding.clone());
        target.runtime_pid = Some(4242);
        let receipt: cutex::agent_management::StockRuntimeReceipt = serde_json::from_value(json!({
            "action_id":"wedged-start", "stage":"spawned", "claim_id":"claim-wedged", "runtime_agent_id":"runtime-wedged", "expected_generation":target.runtime_generation,
            "binding":binding,"publication":null,"error":"readiness incomplete: app-server request failed; replay exact action","updated_at":"2026-10-13T00:00:00Z",
            "review":{
                "subject":{"cutex_session_id":key,"formal_name":"Wedged","durable_sha256":"a".repeat(64),"authority_sha256":"b".repeat(64),"current_project_id":null,"revision":0,"runtime_generation":target.runtime_generation},
                "contract":{"version":2,"native_id":ORIGINAL,"native_home":"/private","bundle_manifest":"/private/manifest","bundle_sha256":"c".repeat(64)},
                "configuration":{"profile_name":"alpha","profile_id":"private-profile","inherited":false,"profile_sha256":"c".repeat(64),"account_sha256":"d".repeat(64),"model":"private-model","reasoning":null,"model_provider":"private","provider":{"name":"private","base_url":"http://127.0.0.1:1/v1","wire_api":"responses","requires_openai_auth":false,"supports_websockets":false},"sandbox":"read-only","approval":"on-request"},"restart":false
            }
        }))
        .unwrap();
        let mut store = cutex::session::model::CutexSessionStore::default();
        store.sessions.insert(key.clone(), target);
        store.explicit_launch_receipts.insert("wedged-start".into(), cutex::agent_management::ExplicitLaunchActionReceipt::Runtime(receipt));
        cutex::session::store::save_cutex_session_store(&store).unwrap();

        let fail = std::rc::Rc::new(std::cell::Cell::new(true));
        let stops = std::rc::Rc::new(std::cell::Cell::new(0u32));
        let detail = std::rc::Rc::new(std::cell::RefCell::new(String::new()));
        {
            let (fail, stops, detail) = (fail.clone(), stops.clone(), detail.clone());
            super::super::management_context::TEST_WEDGED_LAUNCH.with(|hooks| {
                *hooks.borrow_mut() = Some((
                    Box::new(
                        |_: &cutex::session::model::CutexSessionRecord,
                         _: Option<&cutex::agent_management::StockRuntimeReceipt>|
                         -> anyhow::Result<bool> { Ok(true) },
                    ),
                    Box::new(move |record: &cutex::session::model::CutexSessionRecord| -> anyhow::Result<()> {
                        stops.set(stops.get() + 1);
                        anyhow::ensure!(!fail.get(), "process identity unverifiable: start time differs");
                        // The production stop, nested on the sweep's lane
                        // reservation and under its launch lock.
                        let outcome = super::super::native_stop::stop_and_commit(record, true)?;
                        *detail.borrow_mut() = outcome.detail.clone();
                        anyhow::ensure!(outcome.stopped, "runtime stop incomplete: {}", outcome.detail);
                        Ok(())
                    }),
                ));
            });
        }
        let request = SessionDeleteRequest { expected_revision: None, only_if_empty: false, project_recovery: None };
        let claim = || cutex::session::store::load_cutex_session_store().unwrap().sessions[&key].app_server_launch_claim_id.clone();
        let pending = || super::super::owner_admission::launch_claim_sweep_pending(&key);

        // 1. The lane-holding delete never stops: hostBusy, sweep queued.
        let error = delete_for_management(&key, &request).unwrap_err();
        assert_eq!((error.code.as_str(), error.retryable), ("admission_busy", true), "{error:?}");
        assert_eq!(stops.get(), 0);
        assert!(pending());
        assert!(claim().is_some(), "no half delete");

        // 2. The sweep stops outside the locks; the stop fails.
        super::super::owner_admission::sweep_launch_claims_once();
        assert_eq!(stops.get(), 1);
        assert!(!pending(), "a failed stop leaves the queue until an entry asks again");
        assert!(claim().is_some());

        // 3. Every later entry reports the reason and re-queues the sweep.
        let error = delete_for_management(&key, &request).unwrap_err();
        assert_eq!((error.code.as_str(), error.retryable), ("runtime_stop_failed", true), "{error:?}");
        assert_eq!(error.details["reason"], "launchStopFailed");
        assert!(error.details["stopError"].as_str().unwrap().contains("start time differs"), "{error:?}");
        assert!(pending());
        let lane = cutex::management::v2::user_input::session_input_lock(&key).unwrap();
        {
            let _archive_request = lane.reserve().unwrap();
            let error = super::super::management_context::stop_runtime_before_archive(&key).unwrap_err();
            assert_eq!(error.code, "runtime_stop_failed", "{error:?}");
            assert!(error.message.contains("start time differs"), "{error:?}");
        }
        {
            let _start_request = lane.reserve().unwrap();
            let error = super::super::management_context::auto_clear_dead_launch_claim(&key).unwrap_err();
            assert!(!cutex::asks::pause_admission::is_deferred(&error), "{error:#}");
            let failed = cutex::management::v2::server::launch_stop_failed_user_input_error("runtime", &error).unwrap();
            assert!(failed.message.contains("start time differs"));
        }
        assert_eq!(stops.get(), 1, "entries never stop themselves");
        assert!(pending());
        super::super::owner_admission::sweep_launch_claims_once();
        assert_eq!(stops.get(), 2, "the re-queued sweep tried again");
        assert!(claim().is_some());

        // 4. The stop works now: the sweep clears the launch, delete succeeds.
        fail.set(false);
        let error = delete_for_management(&key, &request).unwrap_err();
        assert_eq!(error.code, "runtime_stop_failed", "the last failure still stands: {error:?}");
        super::super::owner_admission::sweep_launch_claims_once();
        assert_eq!(stops.get(), 3);
        assert_eq!(detail.borrow().as_str(), "native_owner_previous_boot", "real stop, nothing signalled");
        assert!(!pending());
        let healed = cutex::session::store::load_cutex_session_store().unwrap();
        assert!(healed.sessions[&key].app_server_launch_claim_id.is_none());
        assert!(healed.sessions[&key].app_server_runtime.is_none());
        let cutex::agent_management::ExplicitLaunchActionReceipt::Runtime(abandoned) =
            &healed.explicit_launch_receipts["wedged-start"] else { panic!("runtime receipt") };
        assert_eq!(abandoned.stage, cutex::agent_management::StockRuntimeStage::Abandoned);
        let receipt = delete_for_management(&key, &request).unwrap();
        assert_eq!(receipt["nativeDelete"], "storageMove");
        super::super::management_context::TEST_WEDGED_LAUNCH.with(|hooks| *hooks.borrow_mut() = None);
        assert!(cutex::session::store::load_cutex_session_store().unwrap().sessions.is_empty());
    }

    /// A native that starts but predates `thread/delete`.
    struct OldNative;

    impl CatalogEndpoint for OldNative {
        fn request(&mut self, method: &str, _: Value) -> Result<Value, CatalogError> {
            Err(CatalogError::Rpc {
                method: method.into(),
                error: cutex::app_server::protocol::RpcError {
                    code: -32600,
                    message: format!("Invalid request: unknown variant `{method}`, expected one of `initialize`"),
                    data: None,
                },
            })
        }

        fn notify(&mut self, _: &str, _: Option<Value>) -> Result<(), CatalogError> {
            Ok(())
        }
    }

    #[test]
    fn a_native_without_thread_delete_falls_back_to_the_storage_move() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-old-native").unwrap();
        let source = shared_home(&test);
        rollout(&source, ORIGINAL, None);
        let outcome = delete_thread(&mut OldNative, &source, ORIGINAL, &test.root().join("recovery")).unwrap();
        assert!(matches!(outcome, NativeOutcome::Unsupported));
        assert!(is_unsupported_method(&rpc("Invalid request: unknown variant `thread/delete`")));
        assert!(!is_unsupported_method(&rpc("thread not found: 019a")));
    }

    #[test]
    fn delete_without_a_native_rollout_succeeds_on_both_attempts() {
        struct ScriptedDelete(std::collections::VecDeque<(&'static str, Result<Value, CatalogError>)>);

        impl CatalogEndpoint for ScriptedDelete {
            fn request(&mut self, method: &str, params: Value) -> Result<Value, CatalogError> {
                assert_eq!(method, "thread/delete");
                let (thread, result) = self.0.pop_front().expect("unexpected native delete");
                assert_eq!(params["threadId"], thread);
                result
            }

            fn notify(&mut self, _: &str, _: Option<Value>) -> Result<(), CatalogError> {
                panic!("delete does not notify the native endpoint")
            }
        }

        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-no-rollout").unwrap();
        let source = shared_home(&test);
        let recovery = test.root().join("recovery");
        let missing = || Err(rpc(&format!("no rollout found for thread id {ORIGINAL}")));
        let mut initial = ScriptedDelete([(ORIGINAL, missing())].into());
        assert!(matches!(delete_thread(&mut initial, &source, ORIGINAL, &recovery).unwrap(), NativeOutcome::Nothing));
        assert!(initial.0.is_empty());

        rollout(&source, ORIGINAL, None);
        rollout(&source, FORK, Some(ORIGINAL));
        adopted_fork(FORK, &source);
        let mut retry = ScriptedDelete([
            (ORIGINAL, Err(rpc("cannot delete original: forked history still references it"))),
            (FORK, Ok(json!({}))),
            (ORIGINAL, missing()),
        ].into());
        assert!(matches!(delete_thread(&mut retry, &source, ORIGINAL, &recovery).unwrap(), NativeOutcome::Nothing));
        assert!(retry.0.is_empty());
        assert_eq!(walk(&recovery.join("fork-copies")).len(), 1);
    }

    #[test]
    fn storage_move_never_breaks_a_fork_that_still_reads_the_history() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-move-fork").unwrap();
        let source = shared_home(&test);
        rollout(&source, ORIGINAL, None);
        rollout(&source, IN_HOME_FORK, Some(ORIGINAL));
        rollout(&source, FORK_OF_FORK, Some(IN_HOME_FORK));
        let recovery = test.root().join("recovery");
        let current = cutex::launch::native_history::current(&source, ORIGINAL).unwrap();
        let refusal = move_rollout_aside(&source, ORIGINAL, &current, &recovery).err().unwrap();
        assert_eq!(refusal.code, "session_referenced");
        assert_eq!(refusal.details["rollouts"].as_array().unwrap().len(), 2, "direct and transitive forks");
        assert_eq!(walk(&source.join("sessions")).len(), 3, "nothing moved");
        assert!(!recovery.join("moved").exists());
    }

    #[test]
    fn storage_move_takes_left_behind_fork_copies_along() {
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-move-leftover").unwrap();
        let source = shared_home(&test);
        rollout(&source, ORIGINAL, None);
        rollout(&source, FORK, Some(ORIGINAL));
        adopted_fork(FORK, &source);
        let recovery = test.root().join("recovery");
        let current = cutex::launch::native_history::current(&source, ORIGINAL).unwrap();
        assert!(matches!(move_rollout_aside(&source, ORIGINAL, &current, &recovery).unwrap(), NativeOutcome::Moved));
        assert!(walk(&source.join("sessions")).is_empty());
        assert_eq!(walk(&recovery.join("fork-copies")).len(), 1);
        assert_eq!(walk(&recovery.join("moved")).len(), 1);
    }

    #[test]
    fn native_refusals_are_classified() {
        assert!(is_fork_reference(&rpc(
            "cannot delete thread 019a: forked history still references it"
        )));
        assert!(is_missing_native_history(&rpc("thread not found: 019a"), "019a"));
        assert!(is_missing_native_history(&rpc("no rollout found for thread id 019a"), "019a"));
        assert!(!is_missing_native_history(&rpc("no rollout found for thread id 019b"), "019a"));
        assert!(!is_missing_native_history(&rpc("no rollout found for thread id 019a: I/O failure"), "019a"));
        assert!(!is_fork_reference(&rpc("thread not found: 019a")));
        assert!(!is_missing_native_history(&CatalogError::Transport("closed".into()), "019a"));
    }

    #[test]
    fn rollout_evidence_only_reports_turns_it_can_see() {
        let dir = std::env::temp_dir().join(format!("cutex-delete-rollout-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let empty = dir.join("empty.jsonl");
        std::fs::write(&empty, "{\"timestamp\":\"t\",\"type\":\"session_meta\",\"payload\":{}}\n").unwrap();
        assert!(!rollout_shows_turns(&empty));
        let used = dir.join("used.jsonl");
        std::fs::write(
            &used,
            "{\"type\":\"session_meta\",\"payload\":{}}\n{\"type\":\"turn_context\",\"payload\":{}}\n",
        )
        .unwrap();
        assert!(rollout_shows_turns(&used));
        assert!(!rollout_shows_turns(&dir.join("missing.jsonl")));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn personal_assistant_empty_session_never_probes_or_deletes_its_thread() {
        let mut row=CutexSessionRecord::new_at("cutex.pa-delete-test".into(),None,
            cutex::platform::host::current_host_name(),"private-fixture".into(),None,"2026-11-28T00:00:00Z".into()).unwrap();
        row.creation_action=Some("human-agent:personal-assistant-pa-00000000000000000000000000000001".into());
        assert_eq!(not_empty_reason(&row),Some("personalAssistant"));
    }

    #[test]
    fn claude_and_unbound_sessions_are_never_empty() {
        let mut record = CutexSessionRecord::new_at(
            "cutex.unbound".into(),
            None,
            "host".into(),
            "/tmp".into(),
            None,
            "2026-10-07T00:00:00Z".into(),
        )
        .unwrap();
        assert_eq!(not_empty_reason(&record), Some("noThread"));
        record.claude_session = Some(cutex::runtime::claude::ClaudeSession {
            deployment: cutex::runtime::claude::ClaudeDeployment {
                python: "/python".into(),
                adapter_source: "/adapter".into(),
                claude_cli: "/claude".into(),
                claude_home: "/claude-home".into(),
                tui_binary: "/claude-tui".into(),
            },
            thread_id: "t".into(),
            state_dir: "/state".into(),
            model: "m".into(),
            effort: None,
            instructions: String::new(),
            allow_write: false,
            allow_exec: false, write_explicit: false, exec_explicit: false,
            native_session_id: None,
            connection_id: None,
            initial_permission_mode: None,
        });
        assert_eq!(not_empty_reason(&record), Some("unsupported"));
    }

    #[cfg(windows)]
    #[test]
    fn windows_claude_delete_holds_ancestors_and_rejects_redirected_state() -> anyhow::Result<()> {
        use cutex::management::v2::session_delete::check_project_member_storage;
        use std::fs;
        let home = crate::cli_app::test_home::IsolatedTestHome::new("claude-pin")?;
        let id = "cutex.claude-pin";
        let native = "5a1c0000-0000-4000-8000-00000000c1a0";
        let account = home.root().join(".claude");
        let mut record = claude_history_fixture::record(id, native, &account);
        let originals = claude_history_fixture::seed(&account, native);
        let runtime = cutex::config::paths::runtime_dir()?;
        let parent = runtime.join("claude");
        let state = parent.join("sessions").join(id);
        fs::write(state.join("marker"), b"state")?;
        let alias = runtime.join("alias");
        cutex::platform::shared_assets::link_directory(&parent, &alias)?;
        record.claude_session.as_mut().unwrap().state_dir = alias.join("sessions").join(id);
        assert!(check_project_member_storage(&record, &[]).is_err());
        assert!(SessionStateGuard::hold(&record).is_err());
        fs::remove_dir(&alias)?;
        record.claude_session.as_mut().unwrap().state_dir = state.clone();
        // A user-supplied external alias to the same native account stays strict.
        let supplied = home.root().join("account");
        cutex::platform::shared_assets::link_directory(&account, &supplied)?;
        record.claude_session.as_mut().unwrap().deployment.claude_home = supplied.clone();
        assert!(check_project_member_storage(&record, &[]).is_err());
        assert!(originals.iter().all(|path| path.exists()));
        fs::remove_dir(&supplied)?;
        record.claude_session.as_mut().unwrap().deployment.claude_home = account;
        let guard = check_project_member_storage(&record, &[])?;
        let (recovery, _recovery_guard) = guard.prepare_recovery(&runtime.join("session-deletes/test"))?;
        assert!(fs::rename(&recovery, runtime.join("other")).is_err());
        assert!(fs::rename(&parent, runtime.join("moved")).is_err());
        assert!(guard.verify(&record)?);
        assert!(matches!(move_claude_state(&record, &recovery, guard), Ok(NativeOutcome::Moved)));
        assert_eq!(fs::read(recovery.join("claude-state/marker"))?, b"state");
        assert!(originals.iter().all(|path| !path.exists()));
        assert!(walk(&recovery.join("claude-history")).iter().any(|path| {
            path.file_name() == Some(std::ffi::OsStr::new(&format!("{native}.jsonl")))
        }));
        assert!(!state.exists());
        fs::rename(&parent, runtime.join("moved"))?;
        Ok(())
    }

    #[test]
    fn claude_delete_moves_history_session_directories_and_account_switch_copies() {
        use super::claude_history_fixture as fixture;
        const NATIVE: &str = "5a1c0000-0000-4000-8000-00000000c1a0";
        const OTHER: &str = "5a1c0000-0000-4000-8000-00000000c1a1";
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-claude-history").unwrap();
        let cutex_dir = cutex::config::paths::config_dir().unwrap();
        // The default account directory is set per deployment and need not be inside cutex's.
        let default_home = test.root().join("claude-default");
        let switched_home = cutex_dir.join("claude-accounts").join("b");
        assert!(!default_home.starts_with(&cutex_dir));
        let id = "cutex.claude-delete-history";
        let record = fixture::record(id, NATIVE, &default_home);
        let mut moved = fixture::seed(&default_home, NATIVE);
        moved.extend(fixture::seed(&switched_home, NATIVE));
        let kept: Vec<_> = [&default_home, &switched_home]
            .into_iter()
            .flat_map(|home| fixture::seed(home, OTHER))
            .collect();
        // Copies an earlier switch into the second account retained there.
        let operation = uuid::Uuid::new_v4();
        let project = switched_home.join("projects/D--work");
        let retained = [
            project.join(format!(".cutex-account-switch-{operation}.transcript")),
            project.join(format!(".cutex-account-switch-{operation}.history")),
            switched_home.join("file-history").join(format!(".cutex-account-switch-{operation}.retained")),
            switched_home.join("tasks").join(format!(".cutex-account-switch-{operation}.retained")),
        ];
        std::fs::write(&retained[0], "older transcript").unwrap();
        for directory in &retained[1..] {
            std::fs::create_dir_all(directory).unwrap();
            std::fs::write(directory.join("older"), "older copy").unwrap();
        }
        moved.extend(retained.iter().cloned());
        let state = &record.claude_session.as_ref().unwrap().state_dir;
        write_json(&state.join("account-switch-binding.json"), &json!({
            "native_id": NATIVE, "homes": [default_home, switched_home], "applied_home": default_home,
        })).unwrap();
        let mut retained_by_home = serde_json::Map::new();
        retained_by_home.insert(switched_home.to_string_lossy().into_owned(), json!([{
            "operation": operation, "native_id": NATIVE,
            "transcript": project.join(format!("{NATIVE}.jsonl")),
            "directories": ["tasks", "file-history"],
        }]));
        write_json(&state.join("account-switch-history.json"), &json!({
            "snapshots": {}, "pending": null, "retained": retained_by_home,
        })).unwrap();
        let mut store = cutex::session::model::CutexSessionStore::default();
        store.sessions.insert(id.into(), record.clone());
        cutex::session::store::save_cutex_session_store(&store).unwrap();

        let receipt = delete_for_management(
            id,
            &SessionDeleteRequest { expected_revision: Some(record.durable_revision()), only_if_empty: false, project_recovery: None },
        )
        .unwrap();
        assert_eq!(receipt["deleted"], true, "{receipt:#}");
        assert_eq!(receipt["nativeDelete"], "claudeState", "{receipt:#}");
        for path in &moved {
            assert!(!path.exists(), "{} was left behind", path.display());
        }
        for path in &kept {
            assert!(path.exists(), "{} of another session was moved", path.display());
        }
        let backup = PathBuf::from(receipt["backupPath"].as_str().unwrap());
        let saved = walk(&backup.join("claude-history"));
        let transcripts: Vec<_> = saved.iter()
            .filter(|path| path.file_name() == Some(std::ffi::OsStr::new(&format!("{NATIVE}.jsonl"))))
            .collect();
        assert_eq!(transcripts.len(), 2, "{saved:#?}");
        assert_eq!(saved.iter().filter(|path| path.ends_with("subagents/workflows/agent-1.jsonl")).count(), 2);
        assert!(saved.iter().any(|path| path.ends_with(format!("projects/D--work/.cutex-account-switch-{operation}.transcript"))));
        let manifest = saved.iter().find(|path| path.extension() == Some(std::ffi::OsStr::new("json"))
            && path.file_name().unwrap().to_string_lossy().starts_with("moves-")).unwrap();
        let manifest: Value = serde_json::from_slice(&std::fs::read(manifest).unwrap()).unwrap();
        let entries: usize = manifest["copies"].as_array().unwrap().iter()
            .map(|copy| copy["entries"].as_array().unwrap().len()).sum();
        assert_eq!(entries, moved.len(), "{manifest:#}");
        assert!(backup.join("claude-state").join("account-switch-history.json").is_file());
        assert!(!cutex::session::store::load_cutex_session_store().unwrap().sessions.contains_key(id));
    }

    /// What the adapter journals for a committed revert: the replaced id stays as a backup.
    fn record_revert(record: &CutexSessionRecord, source: &str, replacement: &str) {
        let session = record.claude_session.as_ref().unwrap();
        let database = rusqlite::Connection::open(session.state_dir.join("state.sqlite3")).unwrap();
        database.execute_batch("CREATE TABLE IF NOT EXISTS session_operations(id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, kind TEXT NOT NULL, state TEXT NOT NULL, data TEXT NOT NULL, created REAL NOT NULL)").unwrap();
        database.execute(
            "INSERT INTO session_operations VALUES(?1,?2,'revert','committed',?3,0)",
            rusqlite::params![
                uuid::Uuid::new_v4().to_string(),
                session.thread_id,
                json!({"sourceSessionId": source, "nativeSessionId": replacement, "historyCommitted": true}).to_string(),
            ],
        ).unwrap();
    }

    fn delete_claude_fixture(record: &CutexSessionRecord) -> (Value, Vec<PathBuf>) {
        let mut store = cutex::session::model::CutexSessionStore::default();
        store.sessions.insert(record.cutex_session_id.clone(), record.clone());
        cutex::session::store::save_cutex_session_store(&store).unwrap();
        let receipt = delete_for_management(
            &record.cutex_session_id,
            &SessionDeleteRequest { expected_revision: Some(record.durable_revision()), only_if_empty: false, project_recovery: None },
        )
        .unwrap();
        assert_eq!(receipt["deleted"], true, "{receipt:#}");
        let backup = PathBuf::from(receipt["backupPath"].as_str().unwrap());
        (receipt, walk(&backup.join("claude-history")))
    }

    #[test]
    fn claude_delete_after_a_revert_moves_the_replaced_history_too() {
        use super::claude_history_fixture as fixture;
        const BEFORE: &str = "5a1c0000-0000-4000-8000-00000000e1a0";
        const AFTER: &str = "5a1c0000-0000-4000-8000-00000000e1a1";
        const OTHER: &str = "5a1c0000-0000-4000-8000-00000000e1a2";
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-claude-revert").unwrap();
        let home = test.root().join("claude-default");
        let record = fixture::record("cutex.claude-delete-revert", AFTER, &home);
        let mut moved = fixture::seed(&home, BEFORE);
        moved.extend(fixture::seed(&home, AFTER));
        let kept = fixture::seed(&home, OTHER);
        record_revert(&record, BEFORE, AFTER);

        let (_, saved) = delete_claude_fixture(&record);
        for path in &moved {
            assert!(!path.exists(), "{} was left behind", path.display());
        }
        for path in &kept {
            assert!(path.exists(), "{} of another session was moved", path.display());
        }
        for id in [BEFORE, AFTER] {
            assert!(saved.iter().any(|path| path.ends_with(format!("projects/D--work/{id}.jsonl"))), "{saved:#?}");
        }
    }

    #[test]
    fn claude_delete_after_a_switch_then_a_revert_moves_every_account_copy() {
        use super::claude_history_fixture as fixture;
        const BEFORE: &str = "5a1c0000-0000-4000-8000-00000000f1a0";
        const AFTER: &str = "5a1c0000-0000-4000-8000-00000000f1a1";
        const OTHER: &str = "5a1c0000-0000-4000-8000-00000000f1a2";
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-claude-switch-revert").unwrap();
        let first = test.root().join("claude-default");
        let second = cutex::config::paths::config_dir().unwrap().join("claude-accounts").join("b");
        // Switched from the first account to the second while the id was BEFORE, then
        // reverted in the second account, which replaced the id with AFTER.
        let record = fixture::record("cutex.claude-delete-switch-revert", AFTER, &second);
        let mut moved = fixture::seed(&first, BEFORE);
        moved.extend(fixture::seed(&second, BEFORE));
        moved.extend(fixture::seed(&second, AFTER));
        let kept: Vec<_> = [&first, &second].into_iter().flat_map(|home| fixture::seed(home, OTHER)).collect();
        let operation = uuid::Uuid::new_v4();
        let project = second.join("projects/D--work");
        let retained = [
            project.join(format!(".cutex-account-switch-{operation}.transcript")),
            second.join("file-history").join(format!(".cutex-account-switch-{operation}.retained")),
        ];
        std::fs::write(&retained[0], "older transcript").unwrap();
        std::fs::create_dir_all(&retained[1]).unwrap();
        std::fs::write(retained[1].join("older"), "older edit").unwrap();
        moved.extend(retained.iter().cloned());
        let state = &record.claude_session.as_ref().unwrap().state_dir;
        write_json(&state.join("account-switch-binding.json"), &json!({
            "native_id": BEFORE, "homes": [first, second], "applied_home": second,
        })).unwrap();
        let mut retained_by_home = serde_json::Map::new();
        retained_by_home.insert(second.to_string_lossy().into_owned(), json!([{
            "operation": operation, "native_id": BEFORE,
            "transcript": project.join(format!("{BEFORE}.jsonl")),
            "directories": ["file-history"],
        }]));
        write_json(&state.join("account-switch-history.json"), &json!({
            "snapshots": {}, "pending": null, "retained": retained_by_home,
        })).unwrap();
        record_revert(&record, BEFORE, AFTER);

        let (_, saved) = delete_claude_fixture(&record);
        for path in &moved {
            assert!(!path.exists(), "{} was left behind", path.display());
        }
        for path in &kept {
            assert!(path.exists(), "{} of another session was moved", path.display());
        }
        assert_eq!(saved.iter().filter(|path| path.ends_with(format!("projects/D--work/{BEFORE}.jsonl"))).count(), 2, "{saved:#?}");
    }

    #[test]
    fn claude_delete_refuses_with_the_reason_when_a_switch_receipt_is_damaged() {
        use super::claude_history_fixture as fixture;
        const NATIVE: &str = "5a1c0000-0000-4000-8000-00000000a1a0";
        let test = crate::cli_app::test_home::IsolatedTestHome::new("delete-claude-bad-receipt").unwrap();
        let home = test.root().join("claude-default");
        let record = fixture::record("cutex.claude-delete-bad-receipt", NATIVE, &home);
        let seeded = fixture::seed(&home, NATIVE);
        let state = &record.claude_session.as_ref().unwrap().state_dir;
        std::fs::write(state.join("account-switch-history.json"), b"{\"retained\": 7}").unwrap();
        let mut store = cutex::session::model::CutexSessionStore::default();
        store.sessions.insert(record.cutex_session_id.clone(), record.clone());
        cutex::session::store::save_cutex_session_store(&store).unwrap();
        let error = delete_for_management(
            &record.cutex_session_id,
            &SessionDeleteRequest { expected_revision: None, only_if_empty: false, project_recovery: None },
        )
        .unwrap_err();
        assert!(error.message.contains("account switch receipts"), "{}", error.message);
        assert!(error.message.contains("account-switch-history.json") || error.message.contains("transfer receipt"), "{}", error.message);
        assert!(seeded.iter().all(|path| path.exists()));
        assert!(cutex::session::store::load_cutex_session_store().unwrap().sessions.contains_key(&record.cutex_session_id));
    }

    #[test]
    fn dsh_sessions_never_probe_codex_for_empty_delete() {
        let mut record = CutexSessionRecord::new_at(
            "cutex.dsh-empty-probe".into(), None, "host".into(), "/tmp".into(), None,
            "2026-10-25T00:00:00Z".into(),
        ).unwrap();
        record.runtime_backend = cutex::session::model::CutexSessionRuntimeBackend::Dsh;
        assert_eq!(not_empty_reason(&record), Some("unsupported"));
        record.codex_session_id = Some(uuid::Uuid::new_v4().to_string());
        assert_eq!(not_empty_reason(&record), Some("unsupported"));
    }
}

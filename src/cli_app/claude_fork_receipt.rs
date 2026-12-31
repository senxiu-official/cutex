use super::*;
use std::path::{Path, PathBuf};

fn regular(path: &Path, directory: bool) -> anyhow::Result<()> {
    let meta = std::fs::symlink_metadata(path)?;
    ensure!(
        if directory { meta.is_dir() } else { meta.is_file() },
        "unexpected Claude fork file type"
    );
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        ensure!(
            meta.file_attributes() & 0x400 == 0,
            "Claude fork path is a reparse point"
        );
    }
    Ok(())
}

fn valid_uuid(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

pub(super) fn target_id(root: &Path, facts: &Value) -> anyhow::Result<String> {
    let target = PathBuf::from(facts["stateDir"].as_str().context("missing fork directory")?);
    let id = target
        .file_name()
        .and_then(|s| s.to_str())
        .context("missing fork identity")?;
    ensure!(
        id.strip_prefix("cutex.").is_some_and(valid_uuid) && root.join(id) == target,
        "unexpected Claude fork destination"
    );
    Ok(id.to_string())
}

fn read(dir: &Path, action: &str) -> anyhow::Result<Value> {
    ensure!(valid_uuid(action), "invalid adapter receipt ID");
    let path = dir.join(format!("{action}.json"));
    regular(dir, true)?;
    regular(&path, false)?;
    ensure!(
        path.metadata()?.len() <= 1024 * 1024,
        "oversized Claude fork receipt"
    );
    let facts: Value = serde_json::from_slice(&std::fs::read(path)?)?;
    ensure!(facts["actionId"] == action, "receipt identity mismatch");
    Ok(facts)
}

pub(super) fn find(source_dir: &Path, explicit: Option<&str>, target: Option<&str>) -> anyhow::Result<Value> {
    let dir = source_dir.join("session-operations");
    regular(source_dir, true)?;
    regular(&dir, true)?;
    if let Some(action) = explicit {
        return read(&dir, action);
    }
    let expected = target.context("missing reserved Claude fork")?;
    let root = source_dir.parent().context("missing Claude session root")?;
    for entry in std::fs::read_dir(&dir)? {
        let path = entry?.path();
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let Some(action) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        if let Ok(facts) = read(&dir, action) {
            if target_id(root, &facts).as_deref().ok() == Some(expected) {
                return Ok(facts);
            }
        }
    }
    anyhow::bail!("waiting for the Claude fork completion receipt")
}

pub(super) fn validate(
    source: &CutexSessionRecord,
    template: &mut CutexSessionRecord,
    root: &Path,
    facts: &Value,
    expected: Option<&cutex::management::v2::request_idempotency::claude_fork_jobs::Intent>,
) -> anyhow::Result<(String, String)> {
    let binding = source.claude_session.as_ref().context("not a Claude source")?;
    let id = target_id(root, facts)?;
    ensure!(
        id != source.cutex_session_id
            && facts["sourceThreadId"] == binding.thread_id
            && facts["state"] == "completed",
        "not a completed fork of this source"
    );
    let target = root.join(&id);
    let thread = facts["threadId"].as_str().context("receipt missing thread ID")?;
    let native = facts["nativeSessionId"]
        .as_str()
        .context("receipt missing native ID")?;
    ensure!(
        valid_uuid(thread)
            && valid_uuid(native)
            && thread != binding.thread_id
            && Some(native) != binding.native_session_id.as_deref(),
        "invalid fork identities"
    );
    if let Some(saved) = expected {
        ensure!(
            saved.target == id
                && saved.thread == thread
                && saved.source_thread == binding.thread_id
                && saved.source == source.cutex_session_id
                && saved.source_profile == source.profile
                && saved.source_home == binding.deployment.claude_home
                && saved.target_home == template.claude_session.as_ref().unwrap().deployment.claude_home,
            "fork reservation changed"
        );
        if let Some(options) = &saved.request.worktree {
            cutex::management::v2::managed_worktrees::verify_fork_checkout(
                &saved.source,
                &saved.request.request_id,
                Path::new(&source.cwd),
                Path::new(&saved.cwd),
                options,
            )?;
            template.cwd.clone_from(&saved.cwd);
        }
        ensure!(saved.cwd == template.cwd, "fork workspace changed");
    }
    ensure!(facts["cwd"] == template.cwd, "receipt is for another workspace");
    regular(root, true)?;
    regular(&target, true)?;
    regular(&target.join("state.sqlite3"), false)?;
    let (model, effort) = cutex::runtime::claude::structure::verified_fork_settings(
        binding,
        facts["actionId"].as_str().context("missing action")?,
        Path::new(facts["stateDir"].as_str().context("missing target")?),
        thread,
        native,
        &template.cwd,
        facts["forkedThroughTurnId"].as_str(),
    )?;
    if !facts["forkedThroughTurnId"].is_null() {
        ensure!(
            cutex::runtime::claude::fork_history::locate_fork_transcript(
                &binding.deployment.claude_home,
                native
            )?
            .is_some(),
            "completed fork transcript unavailable"
        );
    }
    let effort = effort.or_else(|| expected.and_then(|v| v.effort.clone()));
    let dest = template.claude_session.as_mut().unwrap();
    dest.model = model.clone();
    dest.effort = effort
        .as_deref()
        .map(cutex::profiles::appearance::ClaudeEffort::parse)
        .transpose()
        .map_err(|error| failure("fork_reasoning_unavailable", error))?
        .flatten();
    template.model_defaults = Some(model);
    template.reasoning_defaults = effort;
    Ok((id, thread.to_owned()))
}

pub(super) fn same_child(
    record: &CutexSessionRecord,
    id: &str,
    thread: &str,
    native: &str,
    dir: &Path,
) -> bool {
    record.cutex_session_id == id
        && !record.is_retired()
        && record.claude_session.as_ref().is_some_and(|c| {
            c.thread_id == thread && c.state_dir == dir && c.native_session_id.as_deref() == Some(native)
        })
}

pub(super) fn overlaps(
    record: &CutexSessionRecord,
    id: &str,
    thread: &str,
    native: &str,
    dir: &Path,
) -> bool {
    record.cutex_session_id == id
        || record.claude_session.as_ref().is_some_and(|c| {
            c.thread_id == thread || c.state_dir == dir || c.native_session_id.as_deref() == Some(native)
        })
}

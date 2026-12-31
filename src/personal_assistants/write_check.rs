//! A best-effort explicit-file-write reminder, not filesystem containment.
use super::*;
use crate::approvals::{ApprovalKind, ApprovalRequest, ApprovalStore, GateOutcome};
use serde_json::{json, Value};
use std::path::{Component, Path, PathBuf};

pub fn paths(tool: &str, payload: &Value) -> Vec<String> {
    if let Some(compact) = payload.get("_cutexExplicitWrite") {
        return compact["paths"]
            .as_array()
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
    }
    raw_paths(tool, payload)
}

fn raw_paths(tool: &str, payload: &Value) -> Vec<String> {
    let mut paths = Vec::new();
    match tool {
        "apply_patch" | "ApplyPatch" => {
            if let Some(patch) = payload["command"].as_str().or(payload["input"].as_str()) {
                for line in patch.lines() {
                    for prefix in [
                        "*** Add File: ",
                        "*** Update File: ",
                        "*** Delete File: ",
                        "*** Move to: ",
                    ] {
                        if let Some(path) = line.strip_prefix(prefix) {
                            paths.push(path.to_owned());
                        }
                    }
                }
            }
        }
        "Write" | "Edit" | "MultiEdit" | "NotebookEdit" => {
            if let Some(path) = payload["file_path"]
                .as_str()
                .or(payload["path"].as_str())
                .or(payload["notebook_path"].as_str())
            {
                paths.push(path.into());
            }
            if let Some(edits) = payload["edits"].as_array() {
                for edit in edits {
                    if let Some(path) = edit["file_path"].as_str() {
                        paths.push(path.into());
                    }
                }
            }
        }
        _ => {}
    }
    paths.sort();
    paths.dedup();
    paths
}

/// Host hooks send paths and the exact original-payload digest, keeping large
/// ordinary edits within the coordination API's small request body limit.
/// Parse RAW tool fields here: a raw tool input cannot supply compact paths.
pub fn compact_payload(tool: &str, payload: &Value) -> Result<Value> {
    use sha2::{Digest, Sha256};
    Ok(
        json!({"_cutexExplicitWrite":{"paths":raw_paths(tool,payload),
        "sha256":format!("{:x}",Sha256::digest(serde_json::to_vec(payload)?))}}),
    )
}

/// The workspace is supplied by authenticated daemon metadata, never tool input.
pub fn compact_foreign_payload(
    tool: &str,
    payload: &Value,
    cwd: &Path,
    workspace: &Path,
) -> Result<Option<Value>> {
    let own = workspace.canonicalize()?;
    let paths = raw_paths(tool, payload)
        .into_iter()
        .map(|path| canonical_candidate(Path::new(&path), cwd).map(|target| (path, target)))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .filter(|(_, target)| !target.starts_with(&own))
        .map(|(path, _)| path)
        .collect::<Vec<_>>();
    if paths.is_empty() {
        return Ok(None);
    }
    let mut compact = compact_payload(tool, payload)?;
    compact["_cutexExplicitWrite"]["paths"] = json!(paths);
    Ok(Some(compact))
}

fn canonical_candidate(path: &Path, cwd: &Path) -> Result<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_owned()
    } else {
        cwd.join(path)
    };
    #[cfg(windows)]
    if absolute.components().any(|part|matches!(part,Component::Prefix(prefix) if !matches!(prefix.kind(),std::path::Prefix::Disk(_)|std::path::Prefix::VerbatimDisk(_)))) {
        return Err(fault("invalid_paths"));
    }
    let mut resolved = PathBuf::new();
    for part in absolute.components() {
        match part {
            Component::ParentDir => {
                resolved.pop();
            }
            Component::CurDir => {}
            other => resolved.push(other.as_os_str()),
        }
        if resolved.exists() {
            resolved = resolved.canonicalize()?;
        }
    }
    Ok(resolved)
}

fn denied(reason: &str) -> Value {
    json!({"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"deny","permissionDecisionReason":reason}})
}

pub fn check(
    row: &Assistant,
    caller: &str,
    tool: &str,
    payload: &Value,
    cwd: &str,
) -> Result<Value> {
    row.require_active()?;
    let policy = row
        .runtime_policy
        .as_ref()
        .ok_or_else(|| fault("assistant_agent_migration_required"))?;
    policy.validate()?;
    let record = crate::session::store::shared_session_row(caller)?
        .ok_or_else(|| fault("assistant_required"))?;
    super::runtime_policy::validate_record(row, &record)?;
    let full = super::runtime_policy::view(row, Some(&record))["permissionMode"] == "fullAccess";
    if full && !policy.check_in_full_access {
        return Ok(json!({}));
    }
    if let Some(compact) = payload.get("_cutexExplicitWrite") {
        require(
            compact["paths"]
                .as_array()
                .is_some_and(|values| values.iter().all(Value::is_string))
                && compact["sha256"].as_str().is_some_and(|s| {
                    s.len() == 64
                        && s.bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                }),
            "invalid_arguments",
        )?;
    }
    let candidates = paths(tool, payload);
    require(candidates.len() <= 256, "invalid_paths")?;
    let own = super::runtime_policy::workspace(row)?.canonicalize()?;
    let mut targets = BTreeSet::new();
    let mut checked = Vec::new();
    for path in candidates {
        bounded(&path, 4096)?;
        let path = canonical_candidate(Path::new(&path), Path::new(cwd))?;
        if path.starts_with(&own) {
            continue;
        }
        let matches = host::with_directory(|dir| {
            let ids: BTreeSet<_> = dir
                .projects
                .keys()
                .chain(dir.project_states.keys())
                .cloned()
                .collect();
            let mut matches = Vec::new();
            for id in ids {
                let Some((_, state)) = crate::agent_management::project_entry(dir, &id) else {
                    continue;
                };
                let Some(root) = state.workspace_root else {
                    continue;
                };
                let Ok(root) = canonical_candidate(Path::new(&root), Path::new(cwd)) else {
                    continue;
                };
                if !root.is_dir() {
                    continue;
                }
                if path.starts_with(&root) {
                    matches.push((
                        root.components().count(),
                        row.config.project_ref(id.as_str()),
                    ));
                }
            }
            let depth = matches.iter().map(|(n, _)| *n).max();
            Ok(matches
                .into_iter()
                .filter(|(n, _)| Some(*n) == depth)
                .map(|(_, r)| r)
                .collect::<Vec<_>>())
        })?;
        for reference in matches {
            if !policy.authorized_write_projects.contains(&reference) {
                targets.insert(reference);
            }
        }
        checked.push(path.to_string_lossy().into_owned());
    }
    if targets.is_empty() {
        return Ok(json!({}));
    }
    checked.sort();
    checked.dedup();
    let digest = crate::approvals::request_digest(&json!([
        "pa-explicit-write-v1",
        caller,
        record.runtime_generation,
        policy,
        tool,
        payload,
        checked,
        targets
    ]));
    let outcome=ApprovalStore::open_default()?.gate(ApprovalRequest {
        kind:ApprovalKind::PersonalAssistantWrite,reason:"personal_assistant_project_write".into(),requester_cutex_session_id:caller.into(),
        requester_name:Some(row.config.name.clone()),project_id:if targets.len()==1 {targets.first().map(|r|r.project_id.clone())}else{None},
        summary:"Personal Assistant: confirm an explicit write in another project".into(),
        details:json!({"assistantId":row.id,"paths":checked,"projectRefs":targets,"tool":tool}),request_sha256:digest,
    },chrono::Utc::now())?;
    Ok(match outcome {
        GateOutcome::Approved(_)=>json!({}),
        GateOutcome::Pending{record,..}=>denied(&format!("This explicit file write targets another project's workspace. Owner approval is pending ({}) in cutex. After approval, retry the identical edit. Shell and subagent permissions remain governed by the runtime.",record.approval_id)),
        GateOutcome::Denied(record)|GateOutcome::DeniedEarlier(record)=>denied(&format!("The owner denied this cross-project file write ({}). Follow the existing approval flow before requesting it again.",record.approval_id)),
    })
}

/// Native MCP hook errors continue execution. The narrow verified command
/// returns blocking feedback; Windows normalizes child exit failures to deny
/// JSON so the selected PowerShell cannot turn exit 2 into non-blocking exit 1.
pub fn native_hook_options(facade: &Path) -> Result<Vec<(String, toml::Value)>> {
    use sha2::{Digest, Sha256};
    let path = facade
        .to_str()
        .ok_or_else(|| fault("assistant_facade_unverified"))?;
    let command = if cfg!(windows) {
        use base64::Engine;
        let powershell = std::path::PathBuf::from(
            std::env::var_os("SystemRoot").ok_or_else(|| fault("assistant_facade_unverified"))?,
        )
        .join("System32/WindowsPowerShell/v1.0/powershell.exe");
        let powershell_text = powershell
            .to_str()
            .ok_or_else(|| fault("assistant_facade_unverified"))?;
        require(
            powershell.is_absolute()
                && powershell.is_file()
                && !powershell_text
                    .chars()
                    .any(|c| c.is_whitespace() || "\"'%!&|<>^;".contains(c)),
            "assistant_facade_unverified",
        )?;
        // Native uses the selected shell for hooks. PowerShell flattens a
        // nested executable's exit 2 to exit 1; capture failures and emit the
        // supported deny JSON instead. UTF-16 encoded script is shell-neutral
        // on Windows and keeps the verified facade out of PATH resolution.
        let fallback = denied("Personal Assistant project-write check failed; the edit is blocked. Check the cutex connection and retry.");
        let shell_path = if let Some(unc) = path.strip_prefix(r"\\?\UNC\") {
            format!(r"\\{unc}")
        } else {
            path.strip_prefix(r"\\?\").unwrap_or(path).to_owned()
        };
        let script = format!("$ErrorActionPreference='Stop'; try {{ $r=& '{}' --pa-file-write-check 2>&1; if($LASTEXITCODE -ne 0){{throw 'check'}}; $v=($r|Out-String).Trim(); if(($v -ne '{{}}') -and (($v|ConvertFrom-Json).hookSpecificOutput.permissionDecision -ne 'deny')){{throw 'result'}}; [Console]::WriteLine($v) }} catch {{ [Console]::WriteLine('{}') }}; exit 0",shell_path.replace('\'',"''"),fallback);
        let encoded: Vec<u8> = script.encode_utf16().flat_map(u16::to_le_bytes).collect();
        format!(
            "{powershell_text} -NoLogo -NoProfile -NonInteractive -EncodedCommand {}",
            base64::engine::general_purpose::STANDARD.encode(encoded)
        )
    } else {
        format!("'{}' --pa-file-write-check", path.replace('\'', "'\\''"))
    };
    let handler = json!({"type":"command","command":command,
        "async":false,"timeout":30,"statusMessage":"Checking the Personal Assistant project write"});
    let group = json!({"matcher":"apply_patch|ApplyPatch|Write|Edit|MultiEdit","hooks":[handler]});
    // Native's public normalized declaration fingerprint is sorted JSON
    // (event_name + matcher + normalized handler), prefixed by sha256:.
    let mut identity = group.clone();
    identity["event_name"] = json!("pre_tool_use");
    let hash = format!(
        "sha256:{:x}",
        Sha256::digest(serde_json::to_vec(&identity).expect("hook identity"))
    );
    let source = if cfg!(windows) {
        r"C:\<session-flags>\config.toml"
    } else {
        "/<session-flags>/config.toml"
    };
    let key = format!("{source}:pre_tool_use:0:0");
    Ok(vec![
        ("features.hooks".into(), toml::Value::Boolean(true)),
        (
            "hooks.PreToolUse".into(),
            toml::Value::try_from(json!([group])).expect("hook config"),
        ),
        (
            "hooks.state".into(),
            // Native splits dotted -c keys literally, including quoted dots.
            // Put the path-bearing identity inside a TOML table instead.
            toml::Value::try_from(json!({key:{"enabled":true,"trusted_hash":hash}}))
                .expect("hook trust"),
        ),
    ])
}

pub fn is_verification_failure(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<Fault>(),
        Some(Fault("assistant_write_check_unsupported"))
    )
}

/// Verify the declaration loaded by this actual thread, not a warm config host.
pub fn validate_loaded_hook(response: &Value, options: &[(String, toml::Value)]) -> Result<()> {
    let expected: Value = serde_json::to_value(
        &options
            .iter()
            .find(|(key, _)| key == "hooks.PreToolUse")
            .ok_or_else(|| fault("assistant_write_check_unsupported"))?
            .1,
    )?;
    let state: Value = serde_json::to_value(
        &options
            .iter()
            .find(|(key, _)| key == "hooks.state")
            .ok_or_else(|| fault("assistant_write_check_unsupported"))?
            .1,
    )?;
    let (key, trust) = state
        .as_object()
        .and_then(|o| o.iter().next())
        .ok_or_else(|| fault("assistant_write_check_unsupported"))?;
    let valid = response["data"].as_array().is_some_and(|rows| {
        rows.iter().any(|row| {
            row["hooks"].as_array().is_some_and(|hooks| {
                hooks.iter().any(|hook| {
                    hook["eventName"] == "preToolUse"
                        && hook["handlerType"] == "command"
                        && hook["command"] == expected[0]["hooks"][0]["command"]
                        && hook["matcher"] == expected[0]["matcher"]
                        && hook["async"] == false
                        && hook["enabled"] == true
                        && hook["trustStatus"] == "trusted"
                        && hook["key"] == *key
                        && hook["currentHash"] == trust["trusted_hash"]
                })
            })
        })
    });
    require(valid, "assistant_write_check_unsupported")
}

pub fn verify_loaded_native_hook(
    record: &crate::session::model::CutexSessionRecord,
    thread: &str,
    handle: &crate::app_server::client::AppServerHandle,
) -> Result<()> {
    (|| -> Result<()> {
        if !super::runtime_policy::normal_agent(record)? {
            return Ok(());
        }
        let facade = super::runtime_policy::verified_current_facade()?;
        let options = native_hook_options(&facade)?;
        let response = handle.request_with_timeout(
            "hooks/list",
            json!({"threadId":thread}),
            std::time::Duration::from_secs(5),
        )?;
        validate_loaded_hook(&response, &options)?;
        let current = crate::session::store::shared_session_row(&record.cutex_session_id)?
            .ok_or_else(|| fault("assistant_required"))?;
        require(
            current.runtime_generation == record.runtime_generation
                && current.app_server_runtime == record.app_server_runtime
                && current.app_server_launch_claim_id == record.app_server_launch_claim_id
                && current.current_runtime_agent_id == record.current_runtime_agent_id,
            "assistant_write_check_unsupported",
        )
    })()
    .map_err(|_| fault("assistant_write_check_unsupported"))
}

// Allows the exercised 18 MB own-workspace batch while bounding local input
// before JSON allocation or any authenticated coordination request.
const HOOK_INPUT_LIMIT: u64 = 32 * 1024 * 1024;
fn read_hook_event(reader: impl std::io::Read) -> Result<Value> {
    use std::io::Read;
    let mut bytes = Vec::new();
    reader.take(HOOK_INPUT_LIMIT + 1).read_to_end(&mut bytes)?;
    require(bytes.len() as u64 <= HOOK_INPUT_LIMIT, "invalid_arguments")?;
    Ok(serde_json::from_slice(&bytes)?)
}

#[cfg(test)]
#[test]
fn command_hook_bounds_input_including_trailing_json_whitespace() {
    use std::io::Read;
    assert_eq!(read_hook_event(&b"{}"[..]).unwrap(), json!({}));
    let oversized = (&b"{}"[..]).chain(std::io::repeat(b' ').take(HOOK_INPUT_LIMIT));
    let error = read_hook_event(oversized).unwrap_err();
    assert_eq!(error.downcast_ref::<Fault>().unwrap().0, "invalid_arguments");
}

/// Invoked only by `cutex-mcp --pa-file-write-check`. Input is a Native hook
/// event, not an owner instruction. Authority comes from the existing launcher
/// identity and daemon fence. All failures are rendered as blocking exit 2.
pub fn run_command_hook() -> Result<()> {
    use std::io::Write;
    let event = read_hook_event(std::io::stdin().lock())?;
    require(
        event["hook_event_name"] == "PreToolUse",
        "invalid_arguments",
    )?;
    if event.get("agent_id").is_some_and(|v| !v.is_null()) {
        // This reminder intentionally covers the PA's own explicit file tools;
        // native children retain their ordinary runtime boundary.
        std::io::stdout().write_all(b"{}\n")?;
        return Ok(());
    }
    let runtime = crate::role_revision::RuntimeAgentId::new(crate::config::env::var("CUTEX_AGENT_ID")?)
        .map_err(|_| fault("current_agent_required"))?;
    let generation: u64 = crate::config::env::var("CUTEX_RUNTIME_GENERATION")?.parse()?;
    require(generation > 0, "current_agent_required")?;
    let token = crate::config::env::var("CUTEX_AGENT_BUS_TOKEN")?;
    let url = url::Url::parse(&crate::config::env::var("CUTEX_AGENT_BUS_URL")?)?;
    require(
        url.scheme() == "http"
            && url.host_str() == Some("127.0.0.1")
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none()
            && url.username().is_empty()
            && url.password().is_none(),
        "invalid_arguments",
    )?;
    let port = url.port().ok_or_else(|| fault("invalid_arguments"))?;
    let root = crate::agent_bus::client::fetch_mcp_toolset(port, &token, &runtime)?;
    require(root["ok"] == true, "current_agent_required")?;
    let thread = root["parentThreadId"]
        .as_str()
        .ok_or_else(|| fault("current_agent_required"))?;
    let native_thread = crate::session::identity::normalize_codex_session_id(
        event["session_id"]
            .as_str()
            .ok_or_else(|| fault("invalid_arguments"))?,
    )?;
    require(
        native_thread == crate::session::identity::normalize_codex_session_id(thread)?,
        "current_agent_required",
    )?;
    let fence = crate::agent_bus::mcp::CallerFence {
        thread_id: thread.into(),
        generation,
    };
    let tool = event["tool_name"]
        .as_str()
        .ok_or_else(|| fault("invalid_arguments"))?;
    let workspace = root["personalAssistantWorkspace"]
        .as_str()
        .ok_or_else(|| fault("assistant_workspace_missing"))?;
    let cwd = event["cwd"]
        .as_str()
        .ok_or_else(|| fault("invalid_arguments"))?;
    let Some(payload) = compact_foreign_payload(
        tool,
        &event["tool_input"],
        Path::new(cwd),
        Path::new(workspace),
    )?
    else {
        std::io::stdout().write_all(b"{}\n")?;
        return Ok(());
    };
    let arguments = json!({"toolName":tool,"payload":payload,"cwd":cwd});
    let decision = crate::agent_bus::client::submit_pa_write_check(
        port, &token, &runtime, &fence, &arguments,
    )?;
    require(
        decision == json!({}) || decision["hookSpecificOutput"]["permissionDecision"] == "deny",
        "invalid_arguments",
    )?;
    serde_json::to_writer(std::io::stdout().lock(), &decision)?;
    std::io::stdout().write_all(b"\n")?;
    Ok(())
}

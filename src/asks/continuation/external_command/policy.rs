use super::*;
use crate::{
    agent_management::envelope::{ApprovalStrictness, PermissionEnvelope, SandboxLevel},
    session::model::{CutexSessionRecord, CutexSessionRuntimeBackend as Backend},
};
const PERMISSION: &str = "commandSandboxUnsupported";
const APPROVAL: &str = "commandApprovalRequired";

pub(super) struct Launch {
    pub argv: Vec<String>,
    pub executable: PathBuf,
    pub cwd: PathBuf,
    pub image: File,
    pub workdir: File,
    pub proof: Value,
}

pub(super) fn argv(spec: &Spec) -> Check<&[String]> {
    let Spec::Command { argv } = spec else {
        return Err("commandInvalidArguments");
    };
    if !(1..=128).contains(&argv.len())
        || argv.iter().any(|s| s.contains('\0'))
        || argv.iter().map(String::len).sum::<usize>() > 24 * 1024
    {
        return Err("commandInvalidArguments");
    }
    if !Path::new(&argv[0]).is_absolute() {
        return Err("commandAbsoluteExecutableRequired");
    }
    #[cfg(windows)]
    platform::validate_path(Path::new(&argv[0]), true)?;
    Ok(argv)
}

fn permissions(record: &CutexSessionRecord, live: Option<&Value>) -> Check<()> {
    let stored = PermissionEnvelope::from_record(record).map_err(|_| PERMISSION)?;
    if stored.sandbox != SandboxLevel::FullAccess
        || !stored.network_access
        || record.sandbox_network_access == Some(false)
        || !record.sandbox_writable_roots.is_empty()
    {
        return Err(PERMISSION);
    }
    if stored.approval != ApprovalStrictness::Never {
        return Err(APPROVAL);
    }
    // ACP adapters project their launch knobs independently. If they also
    // publish a native snapshot, never overlook conflicting restrictions.
    if live.is_some() || !record.runtime_backend.is_acp() {
        // Missing/stale snapshots don't prove the running thread's mode.
        let settings = live.ok_or("commandLivePermissionsUnavailable")?;
        if settings.get("approvalPolicy").and_then(Value::as_str) != Some("never") {
            return Err(APPROVAL);
        }
        let mut known = false;
        for field in ["sandboxPolicy", "sandbox"] {
            if let Some(policy) = settings.get(field) {
                let name = policy.get("type").unwrap_or(policy).as_str();
                if !matches!(name, Some("dangerFullAccess" | "danger-full-access"))
                    || policy
                        .as_object()
                        .is_some_and(|obj| obj.keys().any(|k| k != "type"))
                {
                    return Err(PERMISSION);
                }
                known = true;
            }
        }
        if let Some(profile) = settings.get("activePermissionProfile") {
            if profile.get("id").unwrap_or(profile).as_str() != Some(":danger-full-access")
                || profile
                    .as_object()
                    .is_some_and(|obj| obj.keys().any(|k| k != "id"))
            {
                return Err(PERMISSION);
            }
            known = true;
        }
        if !known {
            return Err(PERMISSION);
        }
    }
    match record.runtime_backend {
        Backend::Host | Backend::HostForeground => {}
        Backend::ClaudeSubscription => {
            let session = record.claude_session.as_ref().ok_or(PERMISSION)?;
            if !session.allow_exec
                || !session.allow_write
                || crate::runtime::claude::effective_tools(record, session).ok()
                    != Some((true, true))
            {
                return Err("commandToolsDisabled");
            }
        }
        Backend::Kimi | Backend::Dsh | Backend::Antigravity => {
            let session = record.dsh_session.as_ref().ok_or(PERMISSION)?;
            if session.spike
                || session.flavor.backend() != record.runtime_backend
                || crate::runtime::dsh::permission_knobs(record) != ("danger-full-access", "never")
            {
                return Err(PERMISSION);
            }
            if record.runtime_backend == Backend::Antigravity {
                use crate::runtime::acp_approval::{self, Authority};
                let (settings, invalid) = acp_approval::settings(session).map_err(|_| APPROVAL)?;
                if invalid
                    || !acp_approval::supported(session)
                    || settings.authority != Authority::Cutex
                    || !acp_approval::observed(session)
                        .map_err(|_| APPROVAL)?
                        .is_some_and(|active| {
                            active.applied
                                && active.authority == Authority::Cutex
                                && active.mode == settings.applied_mode()
                                && !active.skip_permissions
                                && record.current_runtime_agent_id.as_deref()
                                    == Some(active.runtime_id.as_str())
                        })
                {
                    return Err(APPROVAL);
                }
            }
        }
        _ => return Err("commandRuntimeUnsupported"),
    }
    if !crate::services::agent_api::managed_within_envelope(record, live) {
        return Err(APPROVAL);
    }
    Ok(())
}

pub(super) fn authorize(ctx: &Context, spec: &Spec) -> Check<Launch> {
    let argv = argv(spec)?;
    let session = &ctx.attempt.owner_session_id;
    let record = crate::session::store::session_row_by_key(session)
        .map_err(|_| IDENTITY)?
        .ok_or(IDENTITY)?;
    if &record.cutex_session_id != session
        || !record.agent_enabled
        || record.runtime_generation == 0
        || record.runtime_generation != ctx.attempt.runtime_generation
        || crate::agent_management::agent_execution_blocked(&record)
    {
        return Err(IDENTITY);
    }
    let live = crate::app_server::live_settings::current_for(&record);
    permissions(&record, live.as_ref())?;
    let pid = record.runtime_pid.filter(|p| *p > 0).ok_or(IDENTITY)?;
    if record.runtime_backend == Backend::ClaudeSubscription {
        let session = record.claude_session.as_ref().ok_or(IDENTITY)?;
        let connection = session.connection_id.as_deref().ok_or(IDENTITY)?;
        if record.current_runtime_agent_id.as_deref()
            != Some(format!("claude.{connection}").as_str())
            || crate::runtime::claude::process_receipt::warning(&session.state_dir, pid).is_some()
        {
            return Err(IDENTITY);
        }
    } else {
        use crate::session::boot_fence::{binding_process, with_host_probe, BindingProcess};
        let binding = record.app_server_runtime.as_ref().ok_or(IDENTITY)?;
        if binding.pid != pid
            || with_host_probe(|host| binding_process(binding, host)) != BindingProcess::Same
        {
            return Err(IDENTITY);
        }
    }
    let born = crate::platform::process::process_started_at(pid).map_err(|_| IDENTITY)?;
    platform::same_identity(pid)?;
    let cwd = Path::new(crate::session::service::cutex_session_launch_cwd(&record));
    if record.runtime_backend.is_acp() && Path::new(&record.cwd) != cwd {
        return Err("commandCwdUnverified");
    }
    let mut launch = pin(argv, cwd)?;
    if crate::platform::process::process_started_at(pid).ok() != Some(born) {
        return Err(IDENTITY);
    }
    launch.proof = json!({"files":launch.proof,"pid":pid,"born":born,
        "backend":record.runtime_backend,"generation":record.runtime_generation,
        "owner":session,"runtime":record.current_runtime_agent_id,"argvDigest":digest(&serde_json::to_vec(argv).map_err(|_|CHANGED)?)});
    Ok(launch)
}

pub(super) fn pin(argv: &[String], cwd: &Path) -> Check<Launch> {
    if !cwd.is_absolute() {
        return Err("commandCwdUnverified");
    }
    #[cfg(windows)]
    {
        platform::validate_path(cwd, false)?;
        platform::validate_path(Path::new(&argv[0]), true)?;
    }
    let cwd = cwd.canonicalize().map_err(|_| "commandCwdUnverified")?;
    let executable = Path::new(&argv[0])
        .canonicalize()
        .map_err(|_| "commandExecutableUnavailable")?;
    let (image, workdir, identity) = platform::pin(&executable, &cwd)?;
    let proof = json!({"image":executable,"cwd":cwd,"identity":identity});
    Ok(Launch {
        argv: argv.to_vec(),
        executable,
        cwd,
        image,
        workdir,
        proof,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn never_use_stored_full_access_to_override_live_restrictions() {
        let mut record = CutexSessionRecord::new(
            "cutex.command".into(),
            None,
            "host".into(),
            "/work".into(),
            None,
        )
        .unwrap();
        record.sandbox_mode = Some("danger-full-access".into());
        record.approval_policy = Some("never".into());
        let full = json!({"sandboxPolicy":{"type":"dangerFullAccess"},"approvalPolicy":"never"});
        assert!(permissions(&record, Some(&full)).is_ok());
        assert!(permissions(&record, None).is_err());
        for (field, value) in [
            ("approvalPolicy", json!("on-request")),
            ("approvalPolicy", json!({"granular":true})),
            ("sandboxPolicy", json!({"type":"workspaceWrite"})),
            (
                "sandboxPolicy",
                json!({"type":"dangerFullAccess","networkAccess":false}),
            ),
            ("activePermissionProfile", json!({"id":":read-only"})),
            (
                "activePermissionProfile",
                json!({"id":":danger-full-access", "networkAccess": false}),
            ),
        ] {
            let mut restricted = full.clone();
            restricted[field] = value;
            assert!(permissions(&record, Some(&restricted)).is_err());
        }
        record.sandbox_network_access = Some(false);
        assert_eq!(permissions(&record, Some(&full)), Err(PERMISSION));
        record.sandbox_network_access = None;
        record.sandbox_mode = Some("workspace-write".into());
        assert_eq!(permissions(&record, Some(&full)), Err(PERMISSION));
        record.sandbox_mode = Some("danger-full-access".into());
        record.runtime_backend = Backend::Docker;
        assert!(permissions(&record, Some(&full)).is_err());
    }
}

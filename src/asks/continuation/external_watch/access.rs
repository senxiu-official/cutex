use super::*;
use crate::{
    agent_management::envelope::{effective_tool_permissions, PermissionEnvelope, SandboxLevel},
    artifacts::{
        host,
        paths::{self, PrivateWorkspace},
    },
    services::{
        agent_api,
        store::{self, Caller, ServiceRuntime, ServiceStore},
    },
    session::model::{CutexSessionRecord, CutexSessionRuntimeBackend as Backend},
};
use std::path::{Component, Path};

pub(super) fn resolve(ctx: &Context, spec: &Spec) -> Check<Target> {
    let session = &ctx.attempt.owner_session_id;
    let record = crate::session::store::session_row_by_key(session)
        .map_err(|_| DENIED)?
        .ok_or(DENIED)?;
    let local = crate::platform::host::current_host_name();
    if local == "unknown"
        || record.host_id.trim().is_empty()
        || record.cutex_session_id != *session
        || !record.agent_enabled
        || !record.is_active()
        || record.runtime_generation != ctx.attempt.runtime_generation
        || record.runtime_generation == 0
        || matches!(record.runtime_backend, Backend::Docker | Backend::Future)
        || !crate::runtime::lifecycle::cutex_session_host_is_local(&record.host_id, &local)
        || crate::agent_management::agent_execution_blocked(&record)
    {
        return Err(DENIED);
    }
    let live = crate::app_server::live_settings::current_for(&record);
    let mut envelope = PermissionEnvelope::from_record(&record).map_err(|_| DENIED)?;
    constrain(&mut envelope, live.as_ref())?;
    match spec {
        Spec::File { path, .. } => file(&record, &envelope, path),
        Spec::ProcessExit { pid, started_at } => {
            if !envelope.runs_unsandboxed_without_approval()
                || !agent_api::managed_within_envelope(&record, live.as_ref())
            {
                return Err(DENIED);
            }
            process(*pid, started_at)
        }
        Spec::Http { url } => {
            let endpoint = http::parse(url)?;
            let (_, exec) = effective_tool_permissions(&record).map_err(|_| DENIED)?;
            if !exec || !envelope.network_access {
                return Err(DENIED);
            }
            let port = endpoint.addr.port();
            if crate::config::instance::ensure_port_allowed(port).is_err()
                || crate::services::control_ports::forbidden(port)
            {
                return Err(DENIED);
            }
            let registry = ServiceStore::open_default()
                .map_err(|_| DENIED)?
                .load()
                .map_err(|_| DENIED)?;
            let current = crate::platform::host::current_host_name();
            let mut matches = registry
                .services
                .values()
                .filter(|s| s.host == current && s.port == port);
            let service = matches.next().ok_or(DENIED)?;
            let caller = Caller::Agent {
                cutex_session_id: session.clone(),
                project_id: agent_api::caller_project(session),
            };
            if matches.next().is_some()
                || service.archived
                || service.stopped
                || !matches!(
                    service.runtime,
                    ServiceRuntime::Managed | ServiceRuntime::External
                )
                || !store::may_manage(service, &caller)
            {
                return Err(DENIED);
            }
            let registration = crate::approvals::request_digest(&json!([
                service.slug,
                service.created_at,
                service.owner_cutex_session_id,
                service.project_id,
                service.runtime
            ]));
            Ok(Target::Http {
                registration,
                endpoint,
            })
        }
        Spec::Command { .. } => Err(INVALID),
    }
}

// Apply any more restrictive live fields as a ceiling. A partial settings
// update (including a profile-only update) must never grant new powers.
pub(super) fn constrain(envelope: &mut PermissionEnvelope, live: Option<&Value>) -> Check<()> {
    let Some(live) = live else { return Ok(()) };
    if let Some(profile) = live.get("activePermissionProfile").filter(|v| !v.is_null()) {
        let id = profile["id"].as_str().ok_or(DENIED)?;
        let level = SandboxLevel::parse(id).ok_or(DENIED)?;
        envelope.sandbox = envelope.sandbox.min(level);
        if level != SandboxLevel::FullAccess && id != "cutex-workspace" {
            envelope.network_access = false;
            envelope.writable_roots.clear();
        }
    }
    if let Some(policy) = live.get("sandboxPolicy").or_else(|| live.get("sandbox")) {
        if policy
            .get("readOnlyAccess")
            .is_some_and(|a| a["type"] != "fullAccess" && a != "fullAccess")
        {
            return Err(DENIED);
        }
        match policy["type"].as_str().or_else(|| policy.as_str()) {
            Some("dangerFullAccess" | "danger-full-access") => {}
            Some("workspaceWrite" | "workspace-write") => {
                envelope.sandbox = envelope.sandbox.min(SandboxLevel::WorkspaceWrite);
                envelope.network_access &= policy["networkAccess"] == true;
                envelope.writable_roots.retain(|root| {
                    policy["writableRoots"].as_array().is_some_and(|roots| {
                        roots.iter().any(|p| p.as_str() == Some(root.as_str()))
                    })
                });
            }
            Some("readOnly" | "read-only") => {
                envelope.sandbox = SandboxLevel::ReadOnly;
                envelope.writable_roots.clear();
                envelope.network_access = false;
            }
            _ => return Err(DENIED),
        }
    }
    Ok(())
}

pub(super) fn process(pid: u32, start: &str) -> Check<Target> {
    let started = start.parse::<u64>().map_err(|_| INVALID)?;
    if pid == 0 || pid > i32::MAX as u32 || started == 0 || started.to_string() != start {
        return Err(INVALID);
    }
    Ok(Target::Process { pid, started })
}

fn file(record: &CutexSessionRecord, envelope: &PermissionEnvelope, raw: &str) -> Check<Target> {
    let session = &record.cutex_session_id;
    let cwd = PathBuf::from(crate::session::service::cutex_session_launch_cwd(record));
    let path = absolute(&cwd, raw)?;
    let project = host::session_project(session)
        .and_then(|id| host::project_root(&id).map(|root| (id, root)));
    let root = std::iter::once(cwd)
        .chain(envelope.writable_roots.iter().map(PathBuf::from))
        .chain(project.iter().map(|(_, root)| root.clone()))
        .filter(|root| root.is_absolute() && root.parent().is_some() && path.starts_with(root))
        .max_by_key(|root| root.components().count())
        .ok_or(DENIED)?;
    let relative = path.strip_prefix(&root).map_err(|_| DENIED)?.to_owned();
    if relative.as_os_str().is_empty()
        || relative
            .components()
            .any(|p| !matches!(p, Component::Normal(_)))
    {
        return Err(DENIED);
    }
    let workspace = project
        .as_ref()
        .filter(|(_, dir)| dir == &root)
        .map(|(id, _)| PrivateWorkspace::for_project(session, id, &root))
        .or_else(|| PrivateWorkspace::for_scratch(session, &root))
        .or_else(|| PrivateWorkspace::for_session(session));
    if paths::forbidden_reason_with_workspace(&path, workspace.as_ref()).is_some() {
        return Err(DENIED);
    }
    Ok(Target::File { root, relative })
}

pub(super) fn absolute(cwd: &Path, raw: &str) -> Check<PathBuf> {
    if raw.is_empty()
        || raw.len() > 4096
        || raw.chars().any(char::is_control)
        || raw.starts_with("//")
        || raw.starts_with(r"\\")
        || raw.ends_with(['/', '\\'])
        || raw.split(['/', '\\']).any(|p| matches!(p, "." | ".."))
    {
        return Err(INVALID);
    }
    let path = Path::new(raw);
    if path.is_absolute() {
        return Ok(path.to_owned());
    }
    if path
        .components()
        .any(|p| !matches!(p, Component::Normal(_)))
    {
        return Err(INVALID);
    }
    Ok(cwd.join(path))
}

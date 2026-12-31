use super::*;
use crate::{
    agent_management::{
        current_project_id, effective_presentation, project_entry, AgentActionPhase,
        AgentActionRecord, AgentManagementSnapshot, ManagedAgentRecord, ProjectLifecycle,
    },
    artifacts::store::ArtifactStore,
    asks::store::AskStore,
    management::server::ManagementRuntimeStatusLoader,
    memory::store::project_delete as memory,
    platform::host::current_host_name,
    runtime::lifecycle::cutex_session_host_is_local,
    services::store::{ServiceOwnerScope, ServiceStore},
    session::{
        model::{CutexSessionRecord, CutexSessionRuntimeBackend},
        store::shared_session_row,
    },
};
use serde_json::json;
use std::path::Path;

pub(super) struct Prepared {
    pub preview: ProjectDeletePreview,
    pub plan: journal::Plan,
    pub roster: Value,
}

pub(super) fn members<'a>(
    snapshot: &'a AgentManagementSnapshot,
    project: &ProjectId,
) -> Vec<&'a ManagedAgentRecord> {
    snapshot
        .agents
        .values()
        .filter(|member| current_project_id(snapshot, member).as_ref() == Some(project))
        .collect()
}

pub(super) fn roster(snapshot: &AgentManagementSnapshot, project: &ProjectId) -> Value {
    let agents = members(snapshot, project)
        .into_iter()
        .map(|agent| {
            (
                agent,
                snapshot
                    .current_project_memberships
                    .get(&agent.cutex_session_id),
            )
        })
        .collect::<Vec<_>>();
    json!({
        "project": project_entry(snapshot, project),
        "presentation": snapshot.project_presentations.get(project),
        "operatorGrants": snapshot.operator_grants.get(project),
        "members": agents,
        "pendingActions": pending_actions(snapshot, project).collect::<Vec<_>>(),
    })
}

fn pending_actions<'a>(
    snapshot: &'a AgentManagementSnapshot,
    project: &'a ProjectId,
) -> impl Iterator<Item = &'a AgentActionRecord> {
    snapshot.actions.values().filter(move |action| {
        &action.project_id == project
            && !matches!(
                action.phase,
                AgentActionPhase::Complete | AgentActionPhase::NoWrite | AgentActionPhase::Failure
            )
    })
}

fn action(code: &'static str, path: String, body: Value) -> Remediation {
    Remediation {
        code,
        method: "POST",
        path,
        body,
    }
}

fn project_action(
    code: &'static str,
    project: &ProjectId,
    revision: u64,
    operation: Value,
) -> Remediation {
    action(
        code,
        "/v2/agent-management/project-mutations".into(),
        json!({
            "schema": "cutex/human-management-project-mutation/v1",
            "project_id": project,
            "expected_project_revision": revision,
            "operation": operation,
        }),
    )
}

fn session_action(
    code: &'static str,
    method: &'static str,
    record: &CutexSessionRecord,
    params: Value,
) -> Remediation {
    action(
        code,
        format!("/v2/sessions/{}/cutex/requests", record.cutex_session_id),
        json!({"method": method, "params": params}),
    )
}

fn blocker(code: BlockerCode, target: &BlockerTarget, actions: Vec<Remediation>) -> DeleteBlocker {
    DeleteBlocker {
        code,
        target: target.clone(),
        actions,
    }
}

fn retain(paths: &mut Vec<RetainedPath>, kind: RetainedPathKind, host: &str, path: &str) {
    // The host's path syntax may differ from ours for imported member rows.
    let windows_absolute = path
        .as_bytes()
        .get(1..3)
        .is_some_and(|p| p == b":\\" || p == b":/");
    if Path::new(path).is_absolute()
        || path.starts_with('/')
        || path.starts_with("\\\\")
        || windows_absolute
    {
        paths.push(RetainedPath {
            kind,
            host_id: host.into(),
            path: path.into(),
        });
    }
}

fn count(kind: InventoryKind, count: usize, bytes: Option<u64>) -> DeleteInventory {
    DeleteInventory {
        kind,
        count: count as u64,
        bytes: if count == 0 { Some(0) } else { bytes },
        agenda_records: None,
        member_request_records: None,
    }
}

fn json_size<T: Serialize + ?Sized>(rows: &T) -> anyhow::Result<u64> {
    Ok(serde_json::to_vec(rows)?.len() as u64)
}

pub(super) fn make(
    snapshot: &AgentManagementSnapshot,
    project: &ProjectId,
    runtime: ManagementRuntimeStatusLoader,
    report_running: bool,
) -> anyhow::Result<Option<Prepared>> {
    let Some((authority, state)) = project_entry(snapshot, project) else {
        return Ok(None);
    };
    let host = current_host_name();
    let target = BlockerTarget {
        kind: BlockerTargetKind::Project,
        id: project.to_string(),
        name: effective_presentation(project, snapshot.project_presentations.get(project))
            .display_name,
        host_id: host.clone(),
    };
    let mut blockers = Vec::new();
    let mut retained_paths = Vec::new();
    let mut retained_worktrees = Vec::new();
    if let Some(root) = state.workspace_root.as_deref() {
        retain(
            &mut retained_paths,
            RetainedPathKind::ProjectWorkspace,
            &host,
            root,
        );
    }
    if state.lifecycle != ProjectLifecycle::Archived {
        blockers.push(blocker(
            BlockerCode::ProjectNotArchived,
            &target,
            vec![project_action(
                "archive_project",
                project,
                state.revision,
                json!({"kind":"archive"}),
            )],
        ));
    }
    if let Err(error) = crate::personal_assistants::boundaries::individual_project(project.as_str())
    {
        if error.to_string() != "personal_assistant_lifecycle_managed" {
            return Err(error);
        }
        blockers.push(blocker(BlockerCode::ProjectProtected, &target, vec![]));
    }
    let running = if report_running {
        journal::read(snapshot, project)?
    } else {
        None
    };
    if let Some(journal::Journal::Running {
        action_id,
        preview_digest,
        plan,
        step: _,
        abandoned,
        control_revision,
    }) = running
    {
        let (code, operation, control_code) = if abandoned {
            (BlockerCode::ProjectDeleteAbandoned, "resume", "resume_abandoned_delete")
        } else {
            (BlockerCode::ProjectDeleteInProgress, "abandon", "abandon_delete")
        };
        let mut actions = vec![action(control_code,
            format!("/v2/agent-management/projects/{project}/delete-control"),
            json!({"actionId":action_id,"previewDigest":preview_digest,
                "operation":operation,"expectedControlRevision":control_revision}),
        )];
        if !abandoned {
            actions.insert(0, action(
                "resume_delete",
                format!("/v2/agent-management/projects/{project}/delete"),
                json!({"actionId": action_id, "previewDigest": preview_digest}),
            ));
        }
        return Ok(Some(Prepared {
            preview: ProjectDeletePreview {
                contract_version: CONTRACT_VERSION,
                project_id: project.clone(),
                project_revision: plan.project_revision,
                preview_digest,
                deletes: plan.inventory.clone(),
                members: plan.visible_members.clone(),
                retained_paths: plan.retained_paths.clone(),
                blockers: vec![blocker(code, &target, actions)],
            },
            plan,
            roster: Value::Null,
        }));
    }

    for operation in pending_actions(snapshot, project) {
        let operation_target = BlockerTarget {
            id: operation.action_id.to_string(),
            name: operation
                .reserved_agent_name
                .clone()
                .unwrap_or_else(|| target.name.clone()),
            ..target.clone()
        };
        blockers.push(blocker(
            BlockerCode::ProjectActionPending,
            &operation_target,
            vec![],
        ));
    }
    for batch in crate::agent_management::project_member_lifecycles_pending(snapshot, project)? {
        let batch_target = BlockerTarget {
            id: batch.action_id.to_string(),
            ..target.clone()
        };
        blockers.push(blocker(
            BlockerCode::MemberLifecyclePending,
            &batch_target,
            vec![],
        ));
    }

    let service_store = ServiceStore::open_default()?;
    let registry = service_store.load()?;
    let services = registry
        .services
        .values()
        .filter(|service| {
            service.owner_scope == ServiceOwnerScope::Project
                && service.project_id.as_deref() == Some(project.as_str())
        })
        .collect::<Vec<_>>();
    let mut planned_members = Vec::new();
    let mut delete_members = Vec::new();
    let mut conversations = 0;
    let mut local_copies = 0;
    let mut conversation_bytes = Some(0_u64);
    let mut copy_bytes = Some(0_u64);
    let mut local_members = Vec::new();
    for member in members(snapshot, project) {
        let id = &member.cutex_session_id;
        let row = shared_session_row(id.as_str())?;
        let member_host = row
            .as_ref()
            .map_or(host.as_str(), |record| record.host_id.as_str());
        let member_target = BlockerTarget {
            kind: BlockerTargetKind::Member,
            id: id.as_str().to_owned(),
            name: row
                .as_ref()
                .and_then(|record| record.formal_agent_name.clone())
                .unwrap_or_else(|| member.spec.name.clone()),
            host_id: member_host.to_owned(),
        };
        retain(
            &mut retained_paths,
            RetainedPathKind::UserDirectory,
            member_host,
            &member.spec.cwd,
        );
        let Some(record) = row.as_deref() else {
            blockers.push(blocker(
                BlockerCode::MemberDeleteUnsupported,
                &member_target,
                vec![],
            ));
            continue;
        };
        retain(
            &mut retained_paths,
            RetainedPathKind::UserDirectory,
            member_host,
            &record.cwd,
        );
        for path in &record.sandbox_writable_roots {
            retain(
                &mut retained_paths,
                RetainedPathKind::UserDirectory,
                member_host,
                path,
            );
        }
        if cutex_session_host_is_local(member_host, &host) {
            if let Some(worktree) = super::super::managed_worktrees::ownership::project_delete_retained(record, &member_target.name)? {
                retain(&mut retained_paths, RetainedPathKind::ManagedWorktree, member_host,
                    worktree.path.to_str().ok_or_else(|| anyhow::anyhow!("managed worktree path must be Unicode"))?);
                retained_worktrees.push(worktree);
            }
        }
        let own_director = authority.is_some_and(|auth| &auth.authorized_director_session == id);
        let protected = own_director
            || crate::personal_assistants::lifecycle::protects_session(id.as_str(), Some(record))?;
        if protected {
            let drop_seat = if own_director && state.lifecycle == ProjectLifecycle::Active {
                vec![project_action(
                    "unprotect",
                    project,
                    state.revision,
                    json!({"kind":"clear_director"}),
                )]
            } else if own_director {
                vec![project_action(
                    "restore_project",
                    project,
                    state.revision,
                    json!({"kind":"restore"}),
                )]
            } else {
                vec![]
            };
            blockers.push(blocker(
                BlockerCode::MemberProtected,
                &member_target,
                drop_seat,
            ));
        }
        let supported = cutex_session_host_is_local(member_host, &host)
            && !matches!(record.runtime_backend, CutexSessionRuntimeBackend::Future)
            && (!matches!(
                record.runtime_backend,
                CutexSessionRuntimeBackend::ClaudeSubscription
            ) || record.claude_session.is_some())
            && (!record.runtime_backend.is_acp() || record.dsh_session.is_some());
        if !supported {
            let detach = if state.lifecycle == ProjectLifecycle::Active
                && record.is_active()
                && !own_director
            {
                vec![project_action(
                    "detach_member",
                    project,
                    state.revision,
                    json!({"kind":"detach_member","cutex_session_id":id}),
                )]
            } else {
                vec![]
            };
            blockers.push(blocker(
                BlockerCode::MemberDeleteUnsupported,
                &member_target,
                detach,
            ));
        }
        if record.is_active() {
            let actions = if supported && !protected {
                vec![session_action(
                    "archive_member",
                    "cutex/session/retire",
                    record,
                    json!({
                        "expectedRevision":record.durable_revision(),
                        "expectedRuntimeGeneration":record.runtime_generation,
                    }),
                )]
            } else {
                vec![]
            };
            blockers.push(blocker(
                BlockerCode::MemberNotArchived,
                &member_target,
                actions,
            ));
        } else {
            delete_members.push(DeleteMember {
                session_id: id.clone(),
                name: member_target.name.clone(),
                host_id: member_target.host_id.clone(),
            });
            conversations += 1;
            conversation_bytes = conversation_bytes.and_then(|total| {
                json_size(record)
                    .ok()
                    .and_then(|size| total.checked_add(size))
            });
        }
        let active_turn = if supported {
            runtime(id.as_str())?.and_then(|status| status.active_turn_id)
        } else {
            None
        };
        if record.app_server_launch_claim_id.is_some() || active_turn.is_some() {
            let actions = active_turn.map_or_else(Vec::new, |turn| {
                vec![session_action(
                    "stop_member",
                    "cutex/turn/stop",
                    record,
                    json!({"turnId":turn}),
                )]
            });
            blockers.push(blocker(BlockerCode::MemberBusy, &member_target, actions));
        }
        let references = crate::agent_management::session_delete_references_in(snapshot, id);
        if !references.operator_grant_projects.is_empty()
            || references
                .director_projects
                .iter()
                .any(|other| other != project)
            || registry.services.values().any(|service| {
                service.owner_scope.is_session()
                    && service.owner_cutex_session_id.as_deref() == Some(id.as_str())
            })
        {
            blockers.push(blocker(
                BlockerCode::MemberReferenced,
                &member_target,
                vec![],
            ));
        }
        planned_members.push(journal::Member {
            session_id: id.clone(),
            revision: record.durable_revision(),
        });
        if supported {
            local_members.push((row, member_target));
        }
    }
    let mut member_inventory = Vec::new();
    let local_paths = retained_local_paths(&retained_paths);
    for (row, target) in &local_members {
        let Some(record) = row.as_deref().filter(|record| record.is_retired()) else {
            continue;
        };
        if let Err(error) =
            super::super::session_delete::check_project_member_storage(record, &local_paths)
        {
            eprintln!(
                "project delete preview member {} storage: {error:#}",
                target.id
            );
            blockers.push(blocker(
                BlockerCode::MemberDeleteUnsupported,
                target,
                vec![],
            ));
            continue;
        }
        let adapter_state = record
            .dsh_session
            .as_ref()
            .map(|session| &session.state_dir)
            .or_else(|| {
                record
                    .claude_session
                    .as_ref()
                    .map(|session| &session.state_dir)
            });
        let home = crate::config::paths::config_dir()?;
        let local = if let Some(dir) = adapter_state {
            if dir.try_exists()? {
                let relative = dir.strip_prefix(&home)?;
                let stamp = super::super::storage_cleanup_fs::fingerprint(&home, relative)?;
                Some((Some(stamp.bytes), serde_json::to_value(stamp)?))
            } else {
                None
            }
        } else if let Some(thread) = record.codex_session_id.as_deref() {
            let home = match &record.explicit_launch {
                Some(launch) => launch.native_home.clone(),
                None => crate::launch::local_deployment::LocalDeployment::source_home()?,
            };
            match crate::launch::native_history::current_indexed(&home, thread) {
                Ok(Some(file)) => {
                    let metadata = file.metadata()?;
                    let modified = metadata
                        .modified()
                        .ok()
                        .and_then(|at| at.duration_since(std::time::UNIX_EPOCH).ok());
                    Some((
                        Some(metadata.len()),
                        json!([file, metadata.len(), modified]),
                    ))
                }
                Ok(None) | Err(_) => Some((None, Value::Null)),
            }
        } else {
            None
        };
        if let Some((bytes, stamp)) = local {
            local_copies += 1;
            copy_bytes = copy_bytes
                .zip(bytes)
                .and_then(|(total, bytes)| total.checked_add(bytes));
            member_inventory.push(json!([target.id, stamp]));
        }
        // Native history lives in each copy's own account home, which need not be inside the
        // cutex directory (the default account is configured per deployment).
        let claude_history = crate::runtime::claude::fork_history::session_delete_history(record)
            .and_then(|copies| {
                let mut stamps = Vec::new();
                for copy in &copies {
                    for relative in copy.relative_paths() {
                        let stamp = super::super::storage_cleanup_fs::fingerprint(copy.home(), relative)?;
                        stamps.push((copy.home().join(relative), stamp));
                    }
                }
                Ok((copies.len(), stamps))
            });
        match claude_history {
            Ok((copies, stamps)) => {
                local_copies += copies;
                for (path, stamp) in stamps {
                    copy_bytes = copy_bytes.and_then(|total| total.checked_add(stamp.bytes));
                    member_inventory.push(json!([target.id, path, stamp]));
                }
            }
            Err(error) => {
                eprintln!(
                    "project delete preview member {} Claude history: {error:#}",
                    target.id
                );
                blockers.push(blocker(
                    BlockerCode::MemberDeleteUnsupported,
                    target,
                    vec![],
                ));
            }
        }
        if let Some((hash, bytes)) =
            super::super::archive_records::project_delete_inventory(record)?
        {
            local_copies += 1;
            copy_bytes = copy_bytes.and_then(|total| total.checked_add(bytes));
            member_inventory.push(json!([target.id, hash, bytes]));
        }
    }

    let asks = AskStore::open_default()?.overview_headers(Some(project.as_str()), false)?;
    for ask in asks.iter().filter(|ask|ask.is_open() || ask.syncing) {
        let target = BlockerTarget {
            kind: BlockerTargetKind::Delegation,
            id: ask.ask_id.clone(),
            name: ask.title.clone(),
            host_id: host.clone(),
        };
        let actions = if ask.is_open() {
            vec![action(
                "close_delegation",
                format!("/v2/delegations/{}/stop", ask.ask_id),
                json!({"expectedRevision":ask.revision, "cascade":"none"}),
            )]
        } else {
            vec![]
        };
        blockers.push(blocker(BlockerCode::DelegationOpen, &target, actions));
    }

    let memory = match memory::inventory(project) {
        Ok(inventory) if inventory.unmanaged_entries.is_empty() => inventory,
        Ok(inventory) => {
            blockers.push(blocker(
                BlockerCode::ProjectMemoryUnmanaged,
                &target,
                vec![],
            ));
            inventory
        }
        Err(error) => return Err(error),
    };
    let artifacts = ArtifactStore::open_default()?.project_delete_inventory(project)?;
    let tasks = crate::personal_assistants::project_tasks::inventory(project)?;
    for task in tasks.iter().filter(|task| task.open) {
        let target = BlockerTarget {
            kind: BlockerTargetKind::Task,
            id: task.id.clone(),
            name: task.title.clone(),
            host_id: host.clone(),
        };
        blockers.push(blocker(
            BlockerCode::ProjectTaskOpen,
            &target,
            vec![action(
                "cancel_task",
                format!(
                    "/v2/personal-assistants/{}/requests/{}/cancel",
                    task.assistant, task.id
                ),
                json!({"expectedRevision":task.revision}),
            )],
        ));
    }
    for owned in [
        crate::memory::legacy_project_memory_dir(project)?,
        ArtifactStore::open_default()?.dir().join("blobs"),
        crate::config::paths::runtime_dir()?.join("session-deletes"),
    ] {
        if let Err(error) = ensure_record_storage_separate(&owned, &local_paths) {
            eprintln!("project delete preview {project} storage: {error:#}");
            blockers.push(blocker(BlockerCode::ProjectStorageOverlap, &target, vec![]));
            break;
        }
    }
    let board = crate::management::v2::project_events::project_delete_inventory(project.as_str())?;
    let roster = roster(snapshot, project);
    let deletes = vec![
        count(InventoryKind::ProjectRecord, 1, Some(json_size(&state)?)),
        count(
            InventoryKind::ProjectMemory,
            memory.files.len(),
            Some(memory.files.values().map(|file| file.bytes).sum()),
        ),
        count(
            InventoryKind::Delegations,
            asks.len(),
            // Compact serialized row lengths plus the array delimiters and commas.
            Some(2 + asks.len().saturating_sub(1) as u64 + asks.iter().map(|a|a.bytes).sum::<u64>()),
        ),
        count(
            InventoryKind::Tasks,
            tasks.len(),
            Some(tasks.iter().map(|task| task.bytes).sum()),
        ),
        DeleteInventory {
            kind: InventoryKind::Board,
            count: board.0,
            bytes: Some(board.1),
            agenda_records: crate::project_agendas::Store::for_host()?.delete_inventory(project.as_str())?,
            member_request_records: crate::member_requests::project_inventory(project.as_str())?,
        },
        count(
            InventoryKind::Artifacts,
            artifacts.len(),
            Some(artifacts.iter().map(|artifact| artifact.bytes).sum()),
        ),
        count(
            InventoryKind::Services,
            services.len(),
            Some(json_size(&services)?),
        ),
        count(
            InventoryKind::MemberConversations,
            conversations,
            conversation_bytes,
        ),
        count(InventoryKind::MemberLocalCopies, local_copies, copy_bytes),
    ];
    let preview = ProjectDeletePreview::bind(
        project.clone(),
        state.revision,
        deletes,
        delete_members,
        retained_paths,
        blockers,
        &(
            &roster,
            &planned_members,
            &memory,
            &retained_worktrees,
            tasks,
            member_inventory,
            asks.iter()
                .map(|ask| (&ask.ask_id, ask.revision))
                .collect::<Vec<_>>(),
            board,
            artifacts,
            services,
        ),
    )?;
    let plan = journal::Plan {
        project_revision: state.revision,
        members: planned_members,
        retained_paths: preview.retained_paths.clone(),
        visible_members: preview.members.clone(),
        inventory: preview.deletes.clone(),
        retained_worktrees,
        memory,
    };
    Ok(Some(Prepared {
        preview,
        plan,
        roster,
    }))
}

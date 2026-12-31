use std::collections::BTreeSet;
use std::sync::{Mutex, OnceLock};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use cutex::agent_management::{
    AgentArchiveOperation, AgentArchiveRequest, AgentArchiveRuntime, AgentArchiveStage,
    AgentManagementError as Error, AgentManagementProvider, ProjectId,
};
use cutex::asks::store::{AskState, AskStore};
use cutex::management::control_plane::{
    HumanManagementPrincipal, HumanManagementProjectMutationKind as Operation,
    HumanManagementProjectMutationReceipt as Receipt,
    HumanManagementProjectMutationRequest as Request, ProjectMemberLifecycleResult as Member,
    ProjectMemberLifecycleStatus as Status,
};

use super::super::management_archive::StoppingArchiveRuntime;
use cutex::session::model::CutexSessionRecord;

use super::{
    execute_personal_assistant_project_lifecycle, load_app_server_runtime_status,
    management_agent_provider,
};

// The mutex protects admission metadata only. The execution owns a marker
// while the project receipt and individual archive receipts are reconciled.
static IN_FLIGHT: Mutex<BTreeSet<ProjectId>> = Mutex::new(BTreeSet::new());
static RECOVERY_THREAD: OnceLock<Thread> = OnceLock::new();

struct Flight(ProjectId);

impl Flight {
    fn enter(project: &ProjectId) -> Result<Self, Error> {
        let mut flights = IN_FLIGHT
            .lock()
            .map_err(|_| Error::PersistenceUnavailable)?;
        if !flights.insert(project.clone()) {
            return Err(Error::Conflict("project_member_lifecycle_busy"));
        }
        Ok(Self(project.clone()))
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        IN_FLIGHT
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.0);
    }
}

pub(super) fn execute(
    principal: &HumanManagementPrincipal,
    request: &Request,
) -> Result<Receipt, Error> {
    if !matches!(
        request.operation,
        Operation::Archive { .. } | Operation::Restore | Operation::Remove
    ) {
        return execute_personal_assistant_project_lifecycle(principal, request);
    }
    let result = execute_batch(principal, request);
    if result.is_err() {
        if let Some(worker) = RECOVERY_THREAD.get() {
            worker.unpark();
        }
    }
    result
}

fn execute_batch(
    principal: &HumanManagementPrincipal,
    request: &Request,
) -> Result<Receipt, Error> {
    let _flight = Flight::enter(&request.project_id)?;
    let provider = management_agent_provider()?;
    if matches!(request.operation, Operation::Restore | Operation::Remove) {
        for mut pending in provider.pending_project_member_lifecycles(Some(&request.project_id))? {
            if pending.action_id != request.action_id {
                resume_batch(&provider, &mut pending)?;
            }
        }
    }
    let mut receipt = execute_personal_assistant_project_lifecycle(principal, request)?;
    resume_batch(&provider, &mut receipt)?;
    Ok(receipt)
}

pub(super) fn start_recovery() -> std::io::Result<()> {
    let worker = thread::Builder::new()
        .name("cutex-project-member-recovery".into())
        .spawn(|| {
            let mut last_log: Option<Instant> = None;
            loop {
                let log_deferred =
                    last_log.is_none_or(|at| at.elapsed() >= Duration::from_secs(60));
                match recover_pending(log_deferred) {
                    Ok(false) => {
                        last_log = None;
                        thread::park();
                        continue;
                    }
                    Ok(true) => {}
                    Err(error) if log_deferred => {
                        eprintln!("project member recovery deferred: {error}")
                    }
                    Err(_) => {}
                }
                if log_deferred {
                    last_log = Some(Instant::now());
                }
                thread::park_timeout(Duration::from_secs(15));
            }
        })?;
    let _ = RECOVERY_THREAD.set(worker.thread().clone());
    Ok(())
}

fn recover_pending(log_deferred: bool) -> Result<bool, Error> {
    let provider = management_agent_provider()?;
    let batches = provider.pending_project_member_lifecycles(None)?;
    if batches.is_empty() {
        return Ok(false);
    }
    let mut retry = false;
    for mut batch in batches {
        let outcome = Flight::enter(&batch.project_id)
            .and_then(|_flight| resume_batch(&provider, &mut batch));
        if let Err(error) = outcome {
            retry = true;
            if log_deferred {
                eprintln!(
                    "project member recovery {} deferred: {error}",
                    batch.action_id
                );
            }
        }
    }
    Ok(retry)
}

fn resume_batch(provider: &AgentManagementProvider, receipt: &mut Receipt) -> Result<(), Error> {
    if receipt.member_changes.is_none() {
        return Ok(());
    }
    *receipt = provider.project_member_lifecycle_receipt(&receipt.action_id)?;
    let Some(mut members) = receipt.member_changes.take() else {
        return Err(Error::InvalidStore);
    };
    let result = run_members(
        &mut members,
        |member| apply_member(provider, receipt, member),
        |member| provider.finish_project_member_lifecycle(&receipt.action_id, member),
        |member, code, message| {
            provider.record_project_member_probe_failure(
                &receipt.action_id,
                member,
                code,
                message,
                chrono::Utc::now(),
            )
        },
    );
    receipt.member_changes = Some(members);
    result
}

fn run_members(
    members: &mut [Member],
    mut apply: impl FnMut(&Member) -> Result<Status, Error>,
    mut save: impl FnMut(&Member) -> Result<(), Error>,
    mut record_probe: impl FnMut(&Member, &str, &str) -> Result<Option<Member>, Error>,
) -> Result<(), Error> {
    let mut deferred = None;
    for member in members
        .iter_mut()
        .filter(|member| member.status == Status::Pending)
    {
        match apply(member) {
            Ok(status) => member.status = status,
            Err(Error::ProjectMemberProbeFailed {
                probe,
                code,
                message,
            }) => {
                if let Some(outcome) = record_probe(member, &code, &message)? {
                    *member = outcome;
                } else {
                    deferred.get_or_insert(Error::ProjectMemberProbeFailed {
                        probe,
                        code,
                        message,
                    });
                }
                continue;
            }
            Err(
                error @ (Error::PersistenceUnavailable
                | Error::HostBusy(_)
                | Error::ReconciliationUnavailable(_)),
            ) => {
                deferred.get_or_insert(error);
                continue;
            }
            Err(error) => {
                member.status = Status::Skipped;
                member.reason = Some(error.wire().0);
            }
        }
        save(member)?;
    }
    deferred.map_or(Ok(()), Err)
}

fn apply_member(
    provider: &AgentManagementProvider,
    parent: &Receipt,
    member: &Member,
) -> Result<Status, Error> {
    let id = &member.cutex_session_id;
    let project = &parent.project_id;
    let state = provider.store().snapshot_shared()?;
    let prior = state.agent_archive_actions.get(&member.action_id);
    if let Some(prior) = prior {
        if prior.request.review.cutex_session_id != *id
            || prior.request.review.current_project_id.as_ref() != Some(project)
            || (prior.request.review.operation == AgentArchiveOperation::Restore)
                != member.archive_action_id.is_some()
            || prior.request.reason.as_deref() != Some("project member lifecycle")
        {
            return Err(Error::Conflict("project_member_action_id_collision"));
        }
        if prior.stage == AgentArchiveStage::Committed {
            return Ok(if member.archive_action_id.is_some() {
                Status::Restored
            } else {
                Status::Archived
            });
        }
    }
    cutex::personal_assistants::boundaries::individual_session(id.as_str()).map_err(|error| {
        if error.is::<cutex::personal_assistants::Fault>() {
            Error::Conflict("personal_assistant_lifecycle_managed")
        } else {
            Error::PersistenceUnavailable
        }
    })?;
    let path =
        cutex::session::store::cutex_sessions_path().map_err(|_| Error::PersistenceUnavailable)?;
    let archived_at = member
        .archive_action_id
        .as_ref()
        .map(|action| {
            state
                .agent_archive_actions
                .get(action)
                .and_then(|receipt| receipt.result.as_ref())
                .and_then(|record| record.retired_at.clone())
                .ok_or(Error::Conflict("project_member_archive_receipt_missing"))
        })
        .transpose()?;
    let operation = if archived_at.is_some() {
        AgentArchiveOperation::Restore
    } else {
        AgentArchiveOperation::Archive
    };
    let request = if let Some(prior) = prior {
        prior.request.clone()
    } else {
        let review = provider.review_project_member_archive(parent, &path, member, operation)?;
        if review.current_project_id.as_ref() != Some(project) {
            return Err(Error::Conflict("project_member_changed"));
        }
        AgentArchiveRequest {
            action_id: member.action_id.clone(),
            reason: Some("project member lifecycle".to_string()),
            review,
        }
    };
    let receipt = cutex::agent_management::with_archive_fence_first(None, || {
        provider.execute_project_member_archive(
            parent,
            &path,
            &request,
            &mut MemberArchiveRuntime {
                archived_at,
                runtime: StoppingArchiveRuntime,
            },
        )
    })?;
    match receipt.stage {
        AgentArchiveStage::Committed => Ok(if operation == AgentArchiveOperation::Restore {
            Status::Restored
        } else {
            Status::Archived
        }),
        AgentArchiveStage::StoppedNotArchived => {
            Err(Error::Conflict("project_member_stopped_without_archive"))
        }
        AgentArchiveStage::Uncertain
            if receipt
                .error
                .as_deref()
                .is_some_and(|error| error.starts_with("stop_not_proven:")) =>
        {
            Err(Error::Conflict("stop_not_proven"))
        }
        _ => Err(Error::HostBusy(
            "retry the same project action to reconcile the member receipt".into(),
        )),
    }
}

fn ask_blocker(asks: &AskState, id: &str) -> Option<&'static str> {
    let owner_paused = asks
        .presence
        .get(id)
        .and_then(|presence| presence.agent_pause.as_ref())
        .is_some_and(|pause| pause.by == "owner")
        || asks.pauses.get(id).is_some_and(|pause| {
            pause.origin.as_deref() != Some(cutex::asks::control::ORIGIN_RUNTIME_GATE)
        })
        || asks.project_control.projects.values().any(|pause| {
            pause.pause_id.is_some()
                && pause.members.contains(id)
                && !pause.excluded_session_ids.contains(id)
                && pause.requested_by.as_ref().is_some_and(|actor| {
                    actor.kind == cutex::asks::routing_policy::ActorKind::Owner
                })
        });
    if owner_paused {
        return Some("project_member_owner_paused");
    }
    if asks.asks.values().any(|ask| {
        ask.is_open()
            && AskState::ask_sessions(ask)
                .iter()
                .any(|session| session == id)
    }) {
        return Some("project_member_open_delegations");
    }
    None
}

fn probe_error(probe: &'static str, error: anyhow::Error) -> Error {
    let code = error
        .downcast_ref::<Error>()
        .map(|error| error.wire().0)
        .or_else(|| {
            error
                .downcast_ref::<cutex::asks::store::AskError>()
                .map(|error| error.code.to_owned())
        });
    let message = if code.is_some() {
        error.to_string()
    } else {
        error.root_cause().to_string()
    };
    Error::ProjectMemberProbeFailed {
        probe,
        code: code.unwrap_or_else(|| Error::PersistenceUnavailable.code().to_owned()),
        message,
    }
}

fn archive_blockers(record: &CutexSessionRecord) -> Result<(), Error> {
    let id = &record.cutex_session_id;
    let asks = AskStore::open_default()
        .and_then(|store| store.snapshot())
        .map_err(|error| probe_error("asks", error))?;
    if let Some(reason) = ask_blocker(&asks, id) {
        return Err(Error::Conflict(reason));
    }

    let queue = cutex::management::v2::user_input::user_input_repository()
        .map_err(|error| probe_error("input_queue", error))?;
    if queue
        .pause_state(id)
        .map_err(|error| probe_error("input_queue_pause", error))?
        .is_some_and(|pause| pause.reason == "manual")
    {
        return Err(Error::Conflict("project_member_owner_paused"));
    }
    if !queue
        .list(id)
        .map_err(|error| probe_error("input_queue", error))?
        .1
        .is_empty()
    {
        return Err(Error::Conflict("project_member_queued_input"));
    }
    if super::super::management_archive::runtime_registration_live(record)
        .map_err(|error| probe_error("runtime_registration", error))?
    {
        let status = load_app_server_runtime_status(id)
            .map_err(|error| probe_error("runtime_status", error))?;
        let idle = status.is_some_and(|status| {
            status.connected
                && status.runtime_generation == record.runtime_generation
                && status.active_turn_id.is_none()
                && status
                    .thread_status
                    .as_ref()
                    .and_then(|thread| thread.get("type"))
                    .and_then(serde_json::Value::as_str)
                    == Some("idle")
        });
        if !idle {
            return Err(Error::Conflict("project_member_busy_or_runtime_unverified"));
        }
    }
    Ok(())
}

struct MemberArchiveRuntime {
    archived_at: Option<String>,
    runtime: StoppingArchiveRuntime,
}

impl AgentArchiveRuntime for MemberArchiveRuntime {
    fn prepare(&mut self, record: &CutexSessionRecord, restoring: bool) -> anyhow::Result<()> {
        if !cutex::runtime::lifecycle::cutex_session_host_is_local(
            &record.host_id,
            &cutex::platform::host::current_host_name(),
        ) {
            return Err(Error::Conflict("project_member_cross_host").into());
        }
        if restoring {
            if record.retired_at != self.archived_at {
                return Err(Error::Conflict("project_member_archive_occurrence_changed").into());
            }
        } else {
            archive_blockers(record)?;
        }
        self.runtime.prepare(record, restoring)
    }

    fn stop_and_verify(&mut self, record: &CutexSessionRecord) -> anyhow::Result<()> {
        self.runtime.stop_and_verify(record)
    }

    fn verify_offline(&mut self, record: &CutexSessionRecord) -> anyhow::Result<()> {
        self.runtime.verify_offline(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use cutex::management::server::ManagementRequestContext;
    use serde_json::{Value, json};
    use std::net::{SocketAddr, TcpListener, TcpStream};

    struct Bus {
        address: SocketAddr,
        thread: Option<thread::JoinHandle<()>>,
    }
    impl Drop for Bus {
        fn drop(&mut self) {
            drop(TcpStream::connect(self.address));
            self.thread.take().unwrap().join().unwrap();
        }
    }

    /// An isolated Agent Bus listing no live agents, saved as the test home's Bus port.
    fn fixture_bus() -> Bus {
        use cutex::http::server::{read_simple_http_request, write_json_response};
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let bus = Bus {
            address: listener.local_addr().unwrap(),
            thread: Some(thread::spawn(move || {
                for socket in listener.incoming() {
                    let mut socket = socket.unwrap();
                    socket
                        .set_read_timeout(Some(Duration::from_secs(5)))
                        .unwrap();
                    let Ok(request) = read_simple_http_request(&mut socket) else {
                        break;
                    };
                    assert_eq!(request.path, "/api/agents");
                    write_json_response(&mut socket, 200, "OK", &json!([])).unwrap();
                }
            })),
        };
        cutex::config::instance::validate_isolated_port(bus.address.port(), "fixture Bus").unwrap();
        let config = cutex::profiles::model::CodezConfig {
            agent_bus_port: Some(bus.address.port()),
            ..Default::default()
        };
        cutex::config::store::save_codez_config(&config).unwrap();
        bus
    }

    fn http(context: ManagementRequestContext, method: &str, path: &str, body: Value) -> Value {
        use std::io::Read;
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let (mut socket, _) = listener.accept().unwrap();
        let request = cutex::http::server::SimpleHttpRequest {
            method: method.into(),
            path: path.into(),
            headers: [("authorization".into(), "Bearer root-test".into())]
                .into_iter()
                .collect(),
            body: serde_json::to_vec(&body).unwrap(),
        };
        cutex::management::v2::server::handle_v2_request(
            &mut socket,
            &request,
            Some("fixture-test"),
            Some("root-test"),
            context,
        )
        .unwrap();
        drop(socket);
        let mut response = String::new();
        client.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
    }

    #[test]
    fn project_member_lifecycle_startup_recovers_a_crash_and_http_restore_replays() {
        use cutex::management::v2::managed_worktrees;
        use cutex::session::store::{load_cutex_session_store, save_cutex_session_store};
        fn git(work: &std::path::Path, args: &[&str]) -> String {
            let mut command = std::process::Command::new("git");
            #[cfg(windows)]
            {
                use std::os::windows::process::CommandExt;
                command.creation_flags(0x08000000);
            }
            let output = command.current_dir(work).env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", work.join("missing-gitconfig"))
                .args(args).output().unwrap();
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            String::from_utf8(output.stdout).unwrap().trim().to_owned()
        }
        let home =
            super::super::super::test_home::IsolatedTestHome::new("pm-archive-http").unwrap();
        let _bus = fixture_bus();
        let id = "cutex.project-member-fixture";
        let name = "Project member fixture";
        let work = home.root().join("workspace");
        std::fs::create_dir(&work).unwrap();
        let keep = work.join("keep");
        std::fs::write(&keep, b"preserved project contents").unwrap();
        let component = work.join("component");
        std::fs::create_dir(&component).unwrap();
        std::fs::write(component.join("source"), b"tracked worktree file").unwrap();
        git(&work, &["init", "-q"]);
        git(&work, &["add", "keep", "component/source"]);
        git(&work, &["-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "-qm", "fixture"]);
        let mut checkout = managed_worktrees::prepare("fixture", "project-delete", name, &component,
            &managed_worktrees::WorktreeOption { base_sha: git(&work, &["rev-parse", "HEAD"]) }).unwrap();
        managed_worktrees::mark_native_started(&mut checkout).unwrap();
        let checkout_root = checkout.cwd().parent().unwrap();
        let retained = checkout.cwd().join("uncommitted");
        std::fs::write(&retained, b"preserved worktree changes").unwrap();
        let mut record = CutexSessionRecord::new_at(
            id.into(),
            Some("native-project-fixture".into()),
            cutex::platform::host::current_host_name(),
            checkout.cwd().to_string_lossy().into_owned(),
            None,
            "2026-12-06T00:00:00Z".into(),
        )
        .unwrap();
        record.registration_class = cutex::agent_bus::model::AgentRegistrationClass::Persistent;
        record.agent_enabled = true;
        record.formal_agent_name = Some(name.into());
        record.agent_groups = vec!["fixture".into()];
        record.creation_action = Some(managed_worktrees::creation_action("fixture", "project-delete"));
        let mut sessions = load_cutex_session_store().unwrap();
        sessions.sessions.insert(id.into(), record);
        save_cutex_session_store(&sessions).unwrap();

        let context = super::super::management_request_context();
        let mutations = "/v2/agent-management/project-mutations";
        let mutate = |action: &str, operation: Value| {
            json!({
                "schema":"cutex/human-management-project-mutation/v1",
                "action_id":action,"project_id":"archive-fixture","operation":operation
            })
        };
        http(
            context,
            "POST",
            mutations,
            mutate(
                "create-fixture",
                json!({
                    "kind":"create_project","workspace_root":work,
                    "presentation":{"display_name":"Archive fixture","badge_label":"AF","color":"green"}
                }),
            ),
        );
        let candidates = http(
            context,
            "GET",
            "/v2/agent-management/durable-candidates",
            Value::Null,
        );
        let candidate = candidates
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["cutex_session_id"] == id)
            .unwrap();
        http(
            context,
            "POST",
            "/v2/agent-management/durable-import",
            json!({
                "action_id":"import-fixture","candidate":candidate,"confirmed_formal_name":name,
                "assignment":mutate("seat-member", json!({"kind":"add_member","cutex_session_id":id})),
                "detach":null
            }),
        );

        // Simulate interruption after the project state and member plan
        // committed, before the daemon entered the executor.
        let mut interrupted = context;
        interrupted.execute_management_project_mutation =
            execute_personal_assistant_project_lifecycle;
        let archive = mutate(
            "archive-fixture",
            json!({"kind":"archive","archive_members":true}),
        );
        let pending = http(interrupted, "POST", mutations, archive.clone());
        assert_eq!(pending["member_changes"][0]["status"], "pending");
        assert!(!recover_pending(false).unwrap());
        assert!(load_cutex_session_store().unwrap().sessions[id].is_retired());
        let archived = http(context, "POST", mutations, archive);
        assert_eq!(archived["member_changes"][0]["status"], "archived");
        let restore = mutate("restore-fixture", json!({"kind":"restore"}));
        let restored = http(context, "POST", mutations, restore.clone());
        assert_eq!(restored["member_changes"][0]["status"], "restored");
        assert!(load_cutex_session_store().unwrap().sessions[id].is_active());
        assert_eq!(http(context, "POST", mutations, restore), restored);

        let native = cutex::launch::local_deployment::LocalDeployment::source_home().unwrap();
        let history = native.join("sessions");
        std::fs::create_dir_all(&history).unwrap();
        let rollout = history.join("rollout-2026-12-06T00-00-00-native-project-fixture.jsonl");
        std::fs::write(&rollout, format!("{}\n", json!({
            "type":"session_meta","payload":{"id":"native-project-fixture"},
        }))).unwrap();
        let archived_again = http(
            context, "POST", mutations,
            mutate("archive-project-before-delete", json!({"kind":"archive","archive_members":true})),
        );
        assert_eq!(archived_again["member_changes"][0]["status"], "archived");
        let base = "/v2/agent-management/projects/archive-fixture";
        let owned = http(context, "GET", "/v2/worktrees?projectId=archive-fixture", Value::Null);
        assert_eq!(owned["worktrees"][0]["path"], json!(checkout_root), "{owned:#}");
        let preview = http(context, "GET", &format!("{base}/delete-preview"), Value::Null);
        assert_eq!(preview["blockers"], json!([]), "{preview:#}");
        assert_eq!(preview["members"], json!([{
            "sessionId": id,
            "name": name,
            "hostId": cutex::platform::host::current_host_name(),
        }]));
        assert!(preview["retainedPaths"].as_array().unwrap().iter().any(|entry|
            entry["kind"] == "managed_worktree" && entry["path"] == json!(checkout_root)), "{preview:#}");
        assert!(preview["deletes"].as_array().unwrap().iter().any(|entry|
            entry["kind"] == "member_conversations" && entry["count"] == 1));
        let request = json!({"actionId":"permanent-delete-fixture","previewDigest":preview["previewDigest"]});
        // Exercise the storage fallback without depending on an installed native.
        // The isolated home keeps the test environment lock until after this guard drops.
        struct RestoreCodexProgram(Option<std::ffi::OsString>);
        use cutex::config::env::CUTEX_CODEX_BIN_ENV_VAR;
        impl Drop for RestoreCodexProgram {
            fn drop(&mut self) {
                unsafe {
                    match self.0.take() {
                        Some(program) => std::env::set_var(CUTEX_CODEX_BIN_ENV_VAR, program),
                        None => std::env::remove_var(CUTEX_CODEX_BIN_ENV_VAR),
                    }
                }
            }
        }
        let receipt = {
            let _aliases = crate::cli_app::fixture_env::Aliases::legacy_only(&[CUTEX_CODEX_BIN_ENV_VAR]);
            let _program = RestoreCodexProgram(std::env::var_os(CUTEX_CODEX_BIN_ENV_VAR));
            unsafe {
                std::env::set_var(CUTEX_CODEX_BIN_ENV_VAR, home.root().join("missing-codex.exe"));
            }
            http(context, "POST", &format!("{base}/delete"), request.clone())
        };
        assert_eq!(receipt["state"], "complete");
        assert_eq!(http(context, "POST", &format!("{base}/delete"), request), receipt);
        assert!(!load_cutex_session_store().unwrap().sessions.contains_key(id));
        assert!(!rollout.exists());
        assert_eq!(std::fs::read(keep).unwrap(), b"preserved project contents");
        assert_eq!(std::fs::read(retained).unwrap(), b"preserved worktree changes");
        let worktrees = http(context, "GET", "/v2/worktrees?projectId=archive-fixture", Value::Null);
        assert_eq!(worktrees["worktrees"][0]["bindingState"], "retained", "{worktrees:#}");
        assert_eq!(worktrees["worktrees"][0]["cutexSessionId"], id);
        assert_eq!(worktrees["worktrees"][0]["path"], json!(checkout_root));
        let recovery_root = cutex::config::paths::runtime_dir().unwrap().join("session-deletes");
        assert!(!std::fs::read_dir(recovery_root).unwrap().any(|entry|
            entry.unwrap().file_name().to_string_lossy().starts_with("project-v1-")));
    }

    /// The default Claude account directory is configured per deployment and may sit outside
    /// the cutex directory; its history still previews and deletes with the project.
    #[test]
    fn project_delete_previews_and_deletes_claude_history_outside_the_cutex_directory() {
        use super::super::super::session_delete::claude_history_fixture as fixture;
        use cutex::session::store::{load_cutex_session_store, save_cutex_session_store};
        const NATIVE: &str = "5a1c0000-0000-4000-8000-00000000d1a0";
        const OTHER: &str = "5a1c0000-0000-4000-8000-00000000d1a1";
        let home =
            super::super::super::test_home::IsolatedTestHome::new("pm-claude-delete").unwrap();
        let _bus = fixture_bus();
        let cutex_dir = cutex::config::paths::config_dir().unwrap();
        let default_home = home.root().join("claude-default");
        assert!(!default_home.starts_with(&cutex_dir));
        let work = home.root().join("workspace");
        std::fs::create_dir(&work).unwrap();
        let id = "cutex.project-claude-fixture";
        let name = "Claude fixture";
        let mut record = fixture::record(id, NATIVE, &default_home);
        record.cwd = work.to_string_lossy().into_owned();
        record.registration_class = cutex::agent_bus::model::AgentRegistrationClass::Persistent;
        record.agent_enabled = true;
        record.formal_agent_name = Some(name.into());
        record.agent_groups = vec!["fixture".into()];
        let moved = fixture::seed(&default_home, NATIVE);
        let kept = fixture::seed(&default_home, OTHER);
        let mut sessions = load_cutex_session_store().unwrap();
        sessions.sessions.insert(id.into(), record);
        save_cutex_session_store(&sessions).unwrap();

        let context = super::super::management_request_context();
        let mutations = "/v2/agent-management/project-mutations";
        let mutate = |action: &str, operation: Value| {
            json!({
                "schema":"cutex/human-management-project-mutation/v1",
                "action_id":action,"project_id":"claude-fixture","operation":operation
            })
        };
        http(context, "POST", mutations, mutate("create-claude-fixture", json!({
            "kind":"create_project","workspace_root":work,
            "presentation":{"display_name":"Claude fixture","badge_label":"CF","color":"green"}
        })));
        let candidates = http(context, "GET", "/v2/agent-management/durable-candidates", Value::Null);
        let candidate = candidates.as_array().unwrap().iter()
            .find(|c| c["cutex_session_id"] == id)
            .unwrap_or_else(|| panic!("{candidates:#}"));
        http(context, "POST", "/v2/agent-management/durable-import", json!({
            "action_id":"import-claude-fixture","candidate":candidate,"confirmed_formal_name":name,
            "assignment":mutate("seat-claude-member", json!({"kind":"add_member","cutex_session_id":id})),
            "detach":null
        }));
        let archived = http(context, "POST", mutations,
            mutate("archive-claude-fixture", json!({"kind":"archive","archive_members":true})));
        assert_eq!(archived["member_changes"][0]["status"], "archived", "{archived:#}");

        let base = "/v2/agent-management/projects/claude-fixture";
        let preview = http(context, "GET", &format!("{base}/delete-preview"), Value::Null);
        assert_eq!(preview["blockers"], json!([]), "{preview:#}");
        let conversations = preview["deletes"].as_array().unwrap().iter()
            .find(|entry| entry["kind"] == "member_conversations")
            .unwrap_or_else(|| panic!("{preview:#}"));
        assert!(conversations["count"].as_u64().unwrap() >= 1, "{preview:#}");
        let request = json!({"actionId":"permanent-delete-claude","previewDigest":preview["previewDigest"]});
        let receipt = http(context, "POST", &format!("{base}/delete"), request);
        assert_eq!(receipt["state"], "complete", "{receipt:#}");
        assert!(!load_cutex_session_store().unwrap().sessions.contains_key(id));
        for path in &moved {
            assert!(!path.exists(), "{} was left behind", path.display());
        }
        for path in &kept {
            assert!(path.exists(), "{} of another session was moved", path.display());
        }
    }

    fn pending(id: &str) -> Member {
        Member {
            cutex_session_id: cutex::role_revision::CutexSessionId::new(format!("cutex.{id}"))
                .unwrap(),
            action_id: cutex::agent_management::AgentActionId::new(id).unwrap(),
            archive_action_id: None,
            status: Status::Pending,
            reason: None,
            error_code: None,
            error_message: None,
        }
    }

    #[test]
    fn project_member_lifecycle_retries_only_unsettled_members_and_reports_raw_refusals() {
        let mut members = [pending("a"), pending("b"), pending("c"), pending("d")];
        let mut saved = Vec::new();
        let failure = run_members(
            &mut members,
            |member| match member.action_id.as_str() {
                "a" => Ok(Status::Archived),
                "b" => Err(Error::OwnerActionRequired(
                    "host unavailable for this member".into(),
                )),
                "c" => Err(Error::HostBusy("retry".into())),
                _ => Err(Error::Conflict("requires_exact_persistent_durable_agent")),
            },
            |member| {
                saved.push(member.action_id.as_str().to_owned());
                Ok(())
            },
            |_, _, _| unreachable!("no probe error in this fixture"),
        );
        assert!(matches!(failure, Err(Error::HostBusy(_))));
        assert_eq!(saved, ["a", "b", "d"]);
        assert_eq!(members[1].reason.as_deref(), Some("owner_action_required"));
        assert_eq!(
            members[3].reason.as_deref(),
            Some("requires_exact_persistent_durable_agent")
        );
        run_members(
            &mut members,
            |member| {
                assert_eq!(member.action_id.as_str(), "c");
                Ok(Status::Archived)
            },
            |member| {
                saved.push(member.action_id.as_str().to_owned());
                Ok(())
            },
            |_, _, _| unreachable!("no probe error in this fixture"),
        )
        .unwrap();
        assert_eq!(saved, ["a", "b", "d", "c"]);
    }

    #[test]
    fn project_member_lifecycle_probe_failure_does_not_hold_other_members() {
        let mut members = [pending("probe"), pending("eligible")];
        let mut saved = Vec::new();
        let result = run_members(
            &mut members,
            |member| {
                if member.action_id.as_str() == "probe" {
                    Err(probe_error(
                        "asks",
                        anyhow::Error::msg(cutex::asks::store::AskError::new(
                            "probe_raw_code",
                            "fixture",
                        )),
                    ))
                } else {
                    Ok(Status::Archived)
                }
            },
            |member| {
                saved.push(member.action_id.as_str().to_owned());
                Ok(())
            },
            |member, code, message| {
                assert!(message.ends_with("fixture"));
                assert_eq!(member.action_id.as_str(), "probe");
                assert_eq!(code, "probe_raw_code");
                Ok(None)
            },
        );
        assert!(matches!(
            result,
            Err(Error::ProjectMemberProbeFailed { probe: "asks", .. })
        ));
        assert_eq!(members[0].status, Status::Pending);
        assert_eq!(members[1].status, Status::Archived);
        assert_eq!(saved, ["eligible"]);
    }

    #[test]
    fn project_member_lifecycle_keeps_uncoded_probe_display_message() {
        let error = anyhow::anyhow!("lower-level fixture cause").context("queue read failed");
        let Error::ProjectMemberProbeFailed { code, message, .. } =
            probe_error("input_queue", error)
        else {
            panic!("expected a probe failure");
        };
        assert_eq!(code, "persistence_unavailable");
        assert_eq!(message, "lower-level fixture cause");
    }

    #[test]
    fn project_member_lifecycle_protects_owner_pauses() {
        let mut state = AskState::default();
        let now = chrono::Utc::now();
        cutex::asks::agent_pause::pause(&mut state, "cutex.owner-paused", "owner", None, now);
        cutex::asks::agent_pause::pause(
            &mut state,
            "cutex.director-paused",
            "director",
            Some("cutex.director"),
            now,
        );
        assert_eq!(
            ask_blocker(&state, "cutex.owner-paused"),
            Some("project_member_owner_paused")
        );
        assert_eq!(ask_blocker(&state, "cutex.director-paused"), None);
        cutex::asks::control::owner_pause(&mut state, "cutex.delegation-paused", now);
        assert_eq!(
            ask_blocker(&state, "cutex.delegation-paused"),
            Some("project_member_owner_paused")
        );
    }

    #[test]
    fn project_member_lifecycle_protects_both_sides_of_an_open_delegation() {
        use cutex::asks::{
            model::{AskBody, Requester},
            store::NewAsk,
        };
        let mut state = AskState::default();
        state
            .create_ask(
                NewAsk {
                    owner_project: None,
                    ask_id: None,
                    action_id: "open-delegation".into(),
                    requester: Requester::Agent {
                        cutex_session_id: "cutex.requester".into(),
                        name: None,
                    },
                    target_cutex_session_id: "cutex.recipient".into(),
                    target_name: None,
                    project_id: None,
                    body: AskBody {
                        text: "fixture".into(),
                        text_artifact: None,
                        text_bytes: 7,
                        text_sha256: "fixture".into(),
                        attachments: Vec::new(),
                    },
                    title: None,
                    options: Default::default(),
                    follow_up_of: None,
                    parent_ask: None,
                    gate: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        for id in ["cutex.requester", "cutex.recipient"] {
            assert_eq!(
                ask_blocker(&state, id),
                Some("project_member_open_delegations")
            );
        }
        assert_eq!(ask_blocker(&state, "cutex.unrelated"), None);
    }

    #[test]
    fn project_member_lifecycle_skips_a_cross_host_session_before_loading_local_runtime() {
        let record = CutexSessionRecord::new_at(
            "cutex.remote".into(),
            Some("native-remote".into()),
            "fixture-other-host".into(),
            "/private".into(),
            None,
            "2026-12-06T00:00:00Z".into(),
        )
        .unwrap();
        let mut runtime = MemberArchiveRuntime {
            archived_at: None,
            runtime: StoppingArchiveRuntime,
        };
        for restoring in [false, true] {
            let error = runtime.prepare(&record, restoring).unwrap_err();
            assert!(matches!(
                error.downcast_ref::<Error>(),
                Some(Error::Conflict("project_member_cross_host"))
            ));
        }
    }
}

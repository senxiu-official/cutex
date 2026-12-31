//! Workflow runs in `cutex management serve` (cutex `workflows`, W1).
//!
//! - The real [`StepBackend`]: a step = a hidden quick-chat-style session
//!   (`HumanCreateSessionRequest.hidden`, the author's permission ceiling)
//!   and a workflow ask.
//!   Steps are archived when the run ends. The author's completion notice is
//!   an `automation` user input (`[workflow completion] …`), started at once
//!   when the author is idle, else after its turn.
//! - The service tick (1 s): approvals, runs submitted by the Agent Bus
//!   process, stop requests, retention. The store is created lazily (first
//!   submission); until then the tick only checks for the file.
//! - Routes (root credential):
//!   - `GET /v2/workflows/runs?state=open|closed|all&sessionId=&projectId=&limit=`
//!   - `GET /v2/workflows/runs/{id}[?include=steps,log,result,script]`
//!   - `GET /v2/workflows/runs/{id}/script` · `/result` · `/log?after=&limit=` · `/steps/{key}`
//!   - `POST /v2/workflows/runs` (owner start: `{script, args?, cwd, projectId?, name?, limits?, defaultProfile?, resumeFromRunId?}`)
//!   - `POST /v2/workflows/runs/{id}/stop` · `/resume`
//!   - `DELETE /v2/workflows/runs/{id}` (finished runs; archives step sessions)
//! - Host events: `cutex/workflow/run/changed`, `cutex/workflow/step/changed`,
//!   `cutex/workflow/log` (all with `hostId`), plus `cutex/approvals/changed`.

use crate::platform::lock_accounting::checked_operation;
use std::collections::HashMap;
use std::net::TcpStream;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Value};

use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::management::server::ManagementRequestContext;
use crate::workflows::asks_bridge::{self, AskPoll};
use crate::workflows::engine::{self, ApiError, ExecMode, Facts, StartRequest, StepBackend, StepHandle, StepStart, WorkflowService};
use crate::workflows::facts::LibraryFacts;
use crate::workflows::model::*;
use crate::workflows::store::{RunFilter, WorkflowStore};

pub const PATH: &str = "/v2/workflows/runs";
const TICK: Duration = Duration::from_secs(1);

static CONTEXT: OnceLock<ManagementRequestContext> = OnceLock::new();

fn publish(method: &str, mut params: Value) {
    let Ok(repository) = super::repository::management_v2_repository() else { return };
    if let Some(object) = params.as_object_mut() {
        object.insert("hostId".into(), json!(crate::platform::host::current_host_name()));
    }
    if let Err(error) = super::server::append_cutex_event(
        repository,
        super::services::HOST_EVENT_SESSION_ID,
        super::model::EventCorrelation::default(),
        method,
        params,
    ) {
        eprintln!("workflows: could not publish {method}: {error:#}");
    }
}

fn run_error(error: &super::user_input::UserInputExecutionError) -> RunError {
    RunError { code: error.code.clone(), message: error.message.clone() }
}

struct ManagementSteps {
    context: ManagementRequestContext,
}

fn display_name(step: &StepStart) -> String {
    let label = step.label.clone().unwrap_or_else(|| crate::asks::title_of(&step.title));
    let raw = format!("⧉ {} #{} · {}", step.run_name, step.run_seq, label);
    let cleaned: String = raw.chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
    let mut out: String = cleaned.trim().chars().take(64).collect();
    out = out.trim().to_string();
    if out.is_empty() {
        "workflow step".into()
    } else {
        out
    }
}

fn check_author(author: &Author, cwd: &str, plan: Option<&StepPermissions>) -> Result<(), RunError> {
    let Some(id) = author.session() else { return Ok(()) };
    let current = crate::session::store::shared_session_row(id).ok().flatten()
        .filter(|record| record.cutex_session_id == id && record.cwd == cwd)
        .and_then(|record| crate::workflows::facts::step_permissions(&record).ok());
    if plan.is_none() || current.as_ref() != plan {
        return Err(engine::permissions_changed());
    }
    Ok(())
}

fn launch(step: &StepStart, runtime: &str) -> Result<crate::config::new_thread::LaunchOverrides, RunError> {
    let mut launch = crate::config::new_thread::LaunchOverrides {
        model: step.model.clone(), reasoning_effort: step.effort.clone(), ..Default::default()
    };
    if step.origin.author == Author::Owner {
        if runtime != "claude" {
            launch.sandbox = Some("workspace-write".into());
            launch.approval_policy = Some("never".into());
        }
        return Ok(launch);
    }
    let plan = step.permissions.as_ref().ok_or_else(engine::permissions_changed)?;
    let unsupported = || RunError {
        code: "workflow_permissions_unsupported".into(),
        message: format!("The {runtime} step cannot enforce the author's permissions. Select a compatible account."),
    };
    match runtime {
        "claude" => {
            let (sandbox, approval, mode) = plan.claude_mode().ok_or_else(unsupported)?;
            launch.sandbox = Some(sandbox.into());
            launch.approval_policy = Some(approval.into());
            if sandbox != "danger-full-access" || mode == "bypassPermissions" {
                launch.claude_permission_mode = Some(mode.into());
            }
        }
        "codex" if plan.allow_write && plan.allow_exec => {
            let permissions = &plan.permissions;
            launch.sandbox = Some(permissions.sandbox.clone());
            launch.approval_policy = Some(permissions.approval.clone());
            launch.approvals_reviewer = permissions.approvals_reviewer.clone();
            launch.network_access = Some(permissions.network_access);
            launch.writable_roots = Some(permissions.writable_roots.clone());
        }
        _ => return Err(unsupported()),
    }
    Ok(launch)
}

impl StepBackend for ManagementSteps {
    fn start(&self, step: &StepStart) -> Result<StepHandle, RunError> {
        let (runtime, variant_id) = match &step.profile {
            Some(id) => {
                let facts = LibraryFacts::new().profile_facts(std::slice::from_ref(id))?;
                let account = facts.first().filter(|f| f.id == *id).ok_or_else(|| RunError {
                    code: "account_identity_changed".into(), message: "The approved account is no longer available.".into(),
                })?;
                (account.runtime.clone(), account.variant_id.clone())
            }
            None if step.origin.author == Author::Owner => ("codex".into(), None),
            None => return Err(engine::permissions_changed()),
        };
        check_author(&step.origin.author, &step.cwd, step.permissions.as_ref())?;
        let request_id = format!("wf-{}", crate::workflows::model::sha256_hex(step.action_id.as_bytes()));
        let request = super::human_sessions::HumanCreateSessionRequest {
            request_id,
            cwd: Some(step.cwd.clone()),
            profile: step.profile.clone(),
            variant_id,
            display_name: Some(display_name(step)),
            start: true,
            launch: Some(launch(step, &runtime)?),
            hidden: true,
        };
        let principal = crate::management::control_plane::HumanManagementPrincipal::authenticated();
        let session = (self.context.create_human_session)(&principal, &request).map_err(|e| run_error(&e))?;
        let store = crate::asks::store::AskStore::open_default().map_err(|e| RunError { code: "asks_unavailable".into(), message: format!("{e:#}") })?;
        if let Err(error) = check_author(&step.origin.author, &step.cwd, step.permissions.as_ref()) {
            self.release(&[session]);
            return Err(error);
        }
        let ask = asks_bridge::create_step_ask(&store, &step.origin, &session, &step.action_id, &step.title, &step.brief)?;
        super::asks::publish_pending_notices(&store);
        super::admission::changed(&session);
        Ok(StepHandle { session_id: session, ask_id: ask })
    }

    fn follow_up(&self, run: &RunRecord, session_id: &str, action_id: &str, title: &str, text: &str) -> Result<String, RunError> {
        check_author(&run.author, &run.cwd, run.step_permissions.as_ref())?;
        let store = crate::asks::store::AskStore::open_default().map_err(|e| RunError { code: "asks_unavailable".into(), message: format!("{e:#}") })?;
        let ask = asks_bridge::create_step_ask(&store, &run.step_origin(), session_id, action_id, title, text)?;
        super::asks::publish_pending_notices(&store);
        super::admission::changed(session_id);
        Ok(ask)
    }

    fn find_started_step(&self, action_id: &str) -> Result<Option<StepHandle>, RunError> {
        let lookup = || -> anyhow::Result<_> {
            use crate::asks::model::Requester;
            let store = crate::asks::store::AskStore::open_default()?;
            if let Some(state) = store.peek()? {
                if let Some(ask) = state.find_by_action(&Requester::Owner, action_id) {
                    return Ok(Some(StepHandle { session_id: ask.target_cutex_session_id.clone(), ask_id: ask.ask_id.clone() }));
                }
            }
            Ok(store.archived_by_action(&Requester::Owner, action_id)?.map(|ask|
                StepHandle { session_id: ask.target_cutex_session_id, ask_id: ask.ask_id }))
        };
        lookup().map_err(|error| RunError { code: "asks_unavailable".into(), message: format!("{error:#}") })
    }

    fn poll(&self, ask_ids: &[String]) -> HashMap<String, AskPoll> {
        match crate::asks::store::AskStore::open_default() {
            Ok(store) => asks_bridge::poll(&store, ask_ids),
            Err(_) => HashMap::new(),
        }
    }

    fn stop(&self, ask_id: &str) {
        if let Ok(store) = crate::asks::store::AskStore::open_default() {
            asks_bridge::stop_ask(&store, ask_id);
            super::asks::publish_pending_notices(&store);
        }
    }

    fn release(&self, session_ids: &[String]) {
        for session in session_ids {
            if let Err(error) = (self.context.mutate_session)(session, "cutex/session/retire", json!({"reason": "workflow run ended"})) {
                if error.code != "session_not_found" {
                    eprintln!("workflows: could not archive step session {session}: {}", error.message);
                }
            }
        }
    }

    fn notify_author(&self, session_id: &str, run_id: &str, text: &str) -> Result<engine::NoticeDelivery, String> {
        let roster = crate::agent_management::archive_authority_snapshot_shared().map_err(|error| error.to_string())?;
        if roster.agent_by_session(session_id).is_some_and(|agent| agent.retired_at.is_some()) {
            return Ok(engine::NoticeDelivery::AuthorGone);
        }
        let repository = super::repository::management_v2_repository().map_err(|e| format!("{e:#}"))?;
        let registry = (self.context.load_registry)().map_err(|e| format!("{e:#}"))?;
        let Some(resource) = super::session::session_resource_including_hidden(session_id, &registry, self.context.load_runtime_status, repository)
            .map_err(|e| format!("{e:#}"))? else { return Ok(engine::NoticeDelivery::AuthorGone) };
        if matches!(resource["lifecycle"].as_str(), Some("archived" | "retired")) {
            return Ok(engine::NoticeDelivery::AuthorGone);
        }
        let client_id = format!("workflow-completion-{run_id}");
        let request = super::server::ValidatedCutexRequest {
            request_id: client_id.clone(),
            method: "cutex/userInput/submit".into(),
            params: json!({
                "clientUserMessageId": client_id,
                "origin": {"kind": "automation", "clientId": "cutex-workflows"},
                "strategy": "auto",
                "input": [{"type": "text", "text": text, "text_elements": []}],
            }),
        };
        super::offline_submit::dispatch(
            repository,
            self.context,
            Some(crate::management::control_plane::HumanManagementPrincipal::authenticated()),
            session_id,
            &resource,
            &request,
        )
        .map(|_| engine::NoticeDelivery::Queued)
        .map_err(|e| format!("{}: {}", e.code, e.message))
    }
}

fn exec_mode() -> ExecMode {
    match std::env::current_exe() {
        Ok(exe) => ExecMode::Process(exe),
        Err(_) => ExecMode::InProcess,
    }
}

fn settings() -> engine::WorkflowSettings {
    crate::config::store::load_codez_config().workflows
}

static SERVICE_INIT: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// The host's service; `create` opens (and creates) the store.
fn service(create: bool) -> Option<Arc<WorkflowService>> {
    if let Some(service) = engine::service() {
        return Some(service);
    }
    let context = *CONTEXT.get()?;
    let _guard = SERVICE_INIT.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(service) = engine::service() {
        return Some(service);
    }
    let root = WorkflowStore::default_root().ok()?;
    if !create && !root.join("runs.sqlite3").exists() {
        return None;
    }
    let store = match WorkflowStore::open(&root) {
        Ok(store) => store,
        Err(error) => {
            eprintln!("workflows: store unavailable: {error:#}");
            return None;
        }
    };
    let service = WorkflowService::new(
        store,
        Arc::new(ManagementSteps { context }),
        Arc::new(LibraryFacts::new()),
        exec_mode(),
        crate::approvals::ApprovalStore::open_default().ok(),
        Arc::new(publish),
        Arc::new(settings),
    );
    engine::install(service.clone());
    service.recover();
    Some(service)
}

/// Start the tick thread (management serve).
pub fn start(context: ManagementRequestContext) {
    let _ = CONTEXT.set(context);
    let spawned = std::thread::Builder::new().name("cutex-workflows".into()).spawn(|| loop {
        if let Some(service) = service(false) {
            service.tick();
        }
        checked_operation!(RetrySleep, std::thread::sleep(TICK));
    });
    if let Err(error) = spawned {
        eprintln!("workflows tick warning: {error}");
    }
}

// ---------------------------------------------------------------------------
// HTTP

#[derive(Clone, Debug, PartialEq, Eq)]
enum Route {
    Collection,
    Run(String),
    Script(String),
    Result(String),
    Log(String),
    Step(String, String),
    Stop(String),
    Resume(String),
}

fn valid_run_id(id: &str) -> bool {
    id.starts_with("wr-") && id.len() <= 64 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn valid_step_key(key: &str) -> bool {
    !key.is_empty() && key.len() <= 64 && key.bytes().all(|b| b.is_ascii_hexdigit() || b == b'#')
}

fn parse_path(path: &str) -> Option<Route> {
    if path == PATH {
        return Some(Route::Collection);
    }
    let rest = path.strip_prefix("/v2/workflows/runs/")?;
    let mut parts = rest.splitn(3, '/');
    let id = parts.next()?.to_string();
    if !valid_run_id(&id) {
        return None;
    }
    match (parts.next(), parts.next()) {
        (None, _) => Some(Route::Run(id)),
        (Some("script"), None) => Some(Route::Script(id)),
        (Some("result"), None) => Some(Route::Result(id)),
        (Some("log"), None) => Some(Route::Log(id)),
        (Some("stop"), None) => Some(Route::Stop(id)),
        (Some("resume"), None) => Some(Route::Resume(id)),
        (Some("steps"), Some(key)) => {
            let key = key.replace("%23", "#");
            valid_step_key(&key).then_some(Route::Step(id, key))
        }
        _ => None,
    }
}

pub fn is_path(path: &str) -> bool {
    path == PATH || path.starts_with("/v2/workflows/")
}

fn query(path: &str) -> HashMap<String, String> {
    path.split_once('?')
        .map(|(_, q)| url::form_urlencoded::parse(q.as_bytes()).into_owned().collect())
        .unwrap_or_default()
}

fn reason(status: u16) -> &'static str {
    match status {
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        _ => "Service Unavailable",
    }
}

fn api_error(stream: &mut TcpStream, error: ApiError) -> anyhow::Result<()> {
    let details = if error.details.is_null() { json!({}) } else { error.details.clone() };
    super::server::write_v2_error(stream, error.status, reason(error.status), &error.code, &error.message, error.status == 503, details)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct OwnerStart {
    script: String,
    #[serde(default)]
    args: Value,
    cwd: String,
    #[serde(default)]
    project_id: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    limits: Option<LimitsRequest>,
    #[serde(default)]
    default_profile: Option<String>,
    #[serde(default)]
    resume_from_run_id: Option<String>,
}

/// Socket entry point; the caller has verified the root credential.
pub fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    let path = request.path.split('?').next().unwrap_or(&request.path);
    let Some(route) = parse_path(path) else {
        return api_error(stream, ApiError::new(404, "not_found", "unknown workflows route"));
    };
    let query = query(&request.path);
    // Reads without a store answer empty; writes create it.
    let write = request.method != "GET";
    let Some(service) = service(write) else {
        return match (request.method.as_str(), &route) {
            ("GET", Route::Collection) => write_json_response(stream, 200, "OK", &json!({"hostId": crate::platform::host::current_host_name(), "runs": []})),
            _ if CONTEXT.get().is_none() => api_error(stream, ApiError::new(503, "workflows_unavailable", "workflows are not running in this process")),
            _ => api_error(stream, ApiError::new(404, "run_not_found", "no such workflow run")),
        };
    };
    let store = service.store();
    let result: Result<Value, ApiError> = match (request.method.as_str(), route) {
        ("GET", Route::Collection) => {
            let open = match query.get("state").map(String::as_str) {
                None | Some("all") => None,
                Some("open") => Some(true),
                Some("closed") => Some(false),
                Some(_) => return api_error(stream, ApiError::new(400, "invalid_request", "state: open, closed or all")),
            };
            let limit = query.get("limit").and_then(|l| l.parse::<usize>().ok()).unwrap_or(50).clamp(1, 500);
            store
                .runs(&RunFilter { open, author_session: query.get("sessionId").cloned(), project_id: query.get("projectId").cloned(), limit })
                .map(|runs| json!({"hostId": crate::platform::host::current_host_name(), "runs": runs.iter().map(engine::run_summary).collect::<Vec<_>>()}))
                .map_err(|e| ApiError::new(503, "workflows_unavailable", format!("{e:#}")))
        }
        ("GET", Route::Run(id)) => {
            let include: Vec<String> = query.get("include").map(|v| v.split(',').map(str::to_string).collect()).unwrap_or_default();
            let include: Vec<&str> = include.iter().map(String::as_str).collect();
            service.run_view(&id, &include).map(|run| json!({"run": run}))
        }
        ("GET", Route::Script(id)) => match store.run(&id) {
            Ok(Some(run)) => store
                .read_script(&run.script_sha256)
                .map(|script| json!({"runId": id, "script": script, "scriptSha256": run.script_sha256, "draftPath": run.draft_path}))
                .map_err(|e| ApiError::new(503, "workflows_unavailable", format!("{e:#}"))),
            Ok(None) => Err(ApiError::new(404, "run_not_found", "no such workflow run")),
            Err(e) => Err(ApiError::new(503, "workflows_unavailable", format!("{e:#}"))),
        },
        ("GET", Route::Result(id)) => match store.run(&id) {
            Ok(Some(run)) => Ok(json!({"runId": id, "state": run.state, "result": run.result})),
            Ok(None) => Err(ApiError::new(404, "run_not_found", "no such workflow run")),
            Err(e) => Err(ApiError::new(503, "workflows_unavailable", format!("{e:#}"))),
        },
        ("GET", Route::Log(id)) => {
            let after = query.get("after").and_then(|v| v.parse().ok()).unwrap_or(0);
            let limit = query.get("limit").and_then(|v| v.parse().ok()).unwrap_or(500usize).clamp(1, 2000);
            store.logs(&id, after, limit).map(|lines| json!({"runId": id, "lines": lines})).map_err(|e| ApiError::new(503, "workflows_unavailable", format!("{e:#}")))
        }
        ("GET", Route::Step(id, key)) => match store.step(&id, &key) {
            Ok(Some(step)) => Ok(json!({"step": step})),
            Ok(None) => Err(ApiError::new(404, "step_not_found", "no such step")),
            Err(e) => Err(ApiError::new(503, "workflows_unavailable", format!("{e:#}"))),
        },
        ("POST", Route::Collection) => match serde_json::from_slice::<OwnerStart>(&request.body) {
            Ok(body) => service
                .submit(StartRequest {
                    author: Some(Author::Owner),
                    script: body.script,
                    draft_path: None,
                    args: body.args,
                    name: body.name,
                    reason: body.reason,
                    initiated: None,
                    limits: body.limits.unwrap_or_default(),
                    default_profile: body.default_profile,
                    resume_from_run_id: body.resume_from_run_id,
                    cwd: Some(body.cwd),
                    project_id: body.project_id,
                    start_action_id: None,
                })
                .map(|outcome| json!({"run": engine::run_summary(&outcome.run), "warnings": outcome.warnings})),
            Err(error) => Err(ApiError::new(400, "invalid_request", error.to_string())),
        },
        ("POST", Route::Stop(id)) => service.stop(&id, StopReason::User).map(|run| json!({"run": engine::run_summary(&run)})),
        ("POST", Route::Resume(id)) => service.resume(&id, true).map(|outcome| json!({"run": engine::run_summary(&outcome.run), "warnings": outcome.warnings})),
        ("DELETE", Route::Run(id)) => service.delete(&id).map(|()| json!({"runId": id, "deleted": true})),
        _ => Err(ApiError::new(405, "method_not_allowed", "method not allowed for this workflows route")),
    };
    match result {
        Ok(body) => write_json_response(stream, 200, "OK", &body),
        Err(error) => api_error(stream, error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_parse_strictly() {
        assert_eq!(parse_path("/v2/workflows/runs"), Some(Route::Collection));
        assert_eq!(parse_path("/v2/workflows/runs/wr-abc"), Some(Route::Run("wr-abc".into())));
        assert_eq!(parse_path("/v2/workflows/runs/wr-abc/stop"), Some(Route::Stop("wr-abc".into())));
        assert_eq!(parse_path("/v2/workflows/runs/wr-abc/steps/0a1b%231"), Some(Route::Step("wr-abc".into(), "0a1b#1".into())));
        assert_eq!(parse_path("/v2/workflows/runs/../x"), None);
        assert_eq!(parse_path("/v2/workflows/runs/wr-a/other"), None);
        assert!(is_path("/v2/workflows/runs/wr-a"));
    }

    fn example_step() -> StepStart {
        StepStart {
            run_id: "wr-1".into(),
            run_name: "a\nvery long workflow name that keeps going and going and going".into(),
            run_seq: 12,
            step_key: "k#1".into(),
            label: Some("label".into()),
            profile: None,
            model: None,
            effort: None,
            cwd: "/tmp".into(),
            origin: StepOrigin { author: Author::Owner, plan_approval: None },
            permissions: None,
            title: "t".into(),
            brief: "b".into(),
            action_id: "a".into(),
        }
    }

    #[test]
    fn workflow_launch_cannot_inherit_more_permissive_host_defaults() {
        let mut step = example_step();
        step.origin.author = Author::Agent { cutex_session_id: "cutex.author".into(), name: None };
        assert!(launch(&step, "claude").is_err());
        let mut record = crate::session::model::CutexSessionRecord::new(
            "cutex.00000000-0000-0000-0000-000000000001".into(), None, "local".into(), ".".into(), None,
        ).unwrap();
        record.sandbox_mode = Some("read-only".into());
        record.approval_policy = Some("on-request".into());
        step.permissions = Some(crate::workflows::facts::step_permissions(&record).unwrap());
        let claude = launch(&step, "claude").unwrap();
        assert_eq!(claude.sandbox.as_deref(), Some("read-only"));
        assert_eq!(claude.claude_permission_mode.as_deref(), Some("default"));
        let codex = launch(&step, "codex").unwrap();
        assert_eq!(codex.network_access, Some(false));
        assert_eq!(codex.writable_roots, Some(Vec::new()));
        assert_eq!(codex.approvals_reviewer.as_deref(), Some("user"));
        record.sandbox_mode = Some("danger-full-access".into());
        step.permissions = Some(crate::workflows::facts::step_permissions(&record).unwrap());
        for runtime in ["codex", "claude"] {
            assert_eq!(launch(&step, runtime).unwrap().approval_policy.as_deref(), Some("on-request"));
        }
        step.permissions.as_mut().unwrap().allow_exec = false;
        assert!(launch(&step, "codex").is_err());
        assert_eq!(launch(&step, "claude").unwrap().sandbox.as_deref(), Some("read-only"));
        step.permissions.as_mut().unwrap().allow_exec = true;
        step.permissions.as_mut().unwrap().allow_write = false;
        assert!(launch(&step, "codex").is_err());
        assert_eq!(launch(&step, "claude").unwrap().sandbox.as_deref(), Some("read-only"));
        step.permissions.as_mut().unwrap().permissions.approval = "untrusted".into();
        assert!(launch(&step, "claude").is_err());
    }

    #[test]
    fn step_names_are_bounded_and_clean() {
        let step = example_step();
        let name = display_name(&step);
        assert!(name.chars().count() <= 64 && !name.contains('\n') && name.starts_with("⧉ a very"), "{name}");
    }
}

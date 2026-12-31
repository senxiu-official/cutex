//! `cutex human project …`: owner-initiated Project operations over the
//! Management control plane (capability `owner-rotation`,
//! `/v2/director-rotations`).

use super::management_control_plane::ManagementControlClient;
use anyhow::{ensure, Context};
use cutex::agent_management::{AgentActionId, AgentManagementError, ProjectId};
use cutex::cli::args::{HumanDirectorOptions, HumanProjectCommand};
use cutex::management::control_plane::{
    HumanManagementProjectMutationKind as Operation,
    HumanManagementProjectMutationRequest as Request, HumanManagementProjectMutationSchema,
};
use cutex::platform::lock_accounting::checked_operation;
use cutex::role_revision::CutexSessionId;
use serde_json::{json, Value};
use std::time::Duration;

const PATH: &str = "/v2/director-rotations";
const TIMEOUT: Duration = Duration::from_secs(60);

pub(super) fn run(command: HumanProjectCommand) -> anyhow::Result<()> {
    match command {
        HumanProjectCommand::SetDirector {
            project,
            agent,
            options,
        } => {
            return print_director_change(&project, Some(&agent), options);
        }
        HumanProjectCommand::ClearDirector { project, options } => {
            return print_director_change(&project, None, options);
        }
        HumanProjectCommand::RotateDirector {
            project,
            name,
            profile,
            model,
            effort,
            cwd,
            predecessor,
            handoff_timeout_secs,
            wait,
        } => {
            let client = ManagementControlClient::connect()?;
            let projects = client.projects()?;
            let summary = projects
                .projects
                .iter()
                .find(|summary| summary.project_id.as_str() == project)
                .with_context(|| format!("no active Project {project}"))?;
            let director = summary
                .director_cutex_session_id
                .as_ref()
                .with_context(|| format!("Project {project} has no Director"))?;
            let body = start_body(
                &project,
                director.as_str(),
                summary.authority_epoch,
                &predecessor,
                handoff_timeout_secs,
                json!({"name": name, "profile": profile, "model": model, "reasoningEffort": effort, "cwd": cwd}),
            );
            let started: Value = client.request_with_timeout(
                "POST",
                PATH,
                Some(&serde_json::to_vec(&body)?),
                TIMEOUT,
            )?;
            print_rotation(&started["rotation"]);
            if wait {
                follow(
                    &client,
                    started["rotation"]["rotationId"]
                        .as_str()
                        .unwrap_or_default(),
                )?;
            }
        }
        HumanProjectCommand::Rotation {
            id,
            project,
            cancel,
            continue_without_handoff,
        } => {
            let client = ManagementControlClient::connect()?;
            match (id, project) {
                (Some(id), _) => {
                    let path = match (cancel, continue_without_handoff) {
                        (true, _) => format!("{PATH}/{id}/cancel"),
                        (_, true) => format!("{PATH}/{id}/continue"),
                        _ => format!("{PATH}/{id}"),
                    };
                    let method = if cancel || continue_without_handoff {
                        "POST"
                    } else {
                        "GET"
                    };
                    let body = (method == "POST").then(|| b"{}".to_vec());
                    let value: Value =
                        client.request_with_timeout(method, &path, body.as_deref(), TIMEOUT)?;
                    print_rotation(&value["rotation"]);
                }
                (None, project) => {
                    let mut query = url::form_urlencoded::Serializer::new(String::new());
                    if let Some(project) = project {
                        query.append_pair("projectId", &project);
                    }
                    let value: Value = client.request_with_timeout(
                        "GET",
                        &format!("{PATH}?{}", query.finish()),
                        None,
                        TIMEOUT,
                    )?;
                    let rotations = value["rotations"].as_array().cloned().unwrap_or_default();
                    if rotations.is_empty() {
                        println!("no Director rotations");
                    }
                    for rotation in &rotations {
                        println!("{}", one_line(rotation));
                    }
                }
            }
        }
    }
    Ok(())
}

#[derive(Debug)]
struct DirectorCommandError(Value);

impl std::fmt::Display for DirectorCommandError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl std::error::Error for DirectorCommandError {}

pub(super) fn json_process_error(error: &anyhow::Error) -> Option<Value> {
    error
        .downcast_ref::<DirectorCommandError>()
        .map(|error| error.0.clone())
}

fn director_error(error: anyhow::Error, request: Option<&Request>) -> anyhow::Error {
    use cutex::http::client::HttpStatusError;
    if error.is::<DirectorCommandError>() {
        return error;
    }
    let (code, message, status) = if let Some(http) = error.downcast_ref::<HttpStatusError>() {
        (
            http.code.clone(),
            http.message.clone().unwrap_or_else(|| error.to_string()),
            Some(http.status),
        )
    } else if let Some(local) = error.downcast_ref::<AgentManagementError>() {
        (Some(local.code().into()), local.to_string(), None)
    } else {
        (None, format!("{error:#}"), None)
    };
    let mut output = json!({"error": {"message": message}});
    if let Some(code) = code {
        output["error"]["code"] = json!(code);
    }
    if let Some(status) = status {
        output["error"]["status"] = json!(status);
    }
    if let Some(request) = request {
        output["request"] = json!(request);
    }
    DirectorCommandError(output).into()
}

fn print_director_change(
    project: &str,
    agent: Option<&str>,
    options: HumanDirectorOptions,
) -> anyhow::Result<()> {
    let result = (|| {
        let client = ManagementControlClient::connect()?;
        let project = ProjectId::new(project)?;
        let target = agent
            .map(super::human::resolve_id)
            .transpose()?
            .map(|id| CutexSessionId::new(id).map_err(|error| anyhow::anyhow!("{error}")))
            .transpose()?;
        change_director(&client, project, target, options)
    })()
    .map_err(|error| director_error(error, None))?;
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}

fn change_director(
    client: &ManagementControlClient,
    project: ProjectId,
    target: Option<CutexSessionId>,
    options: HumanDirectorOptions,
) -> anyhow::Result<Value> {
    if let Some(path) = options.replay_request {
        let saved: Value = serde_json::from_slice(&std::fs::read(path)?)?;
        let request: Request =
            serde_json::from_value(saved.get("request").cloned().unwrap_or(saved))?;
        let same_target = match &request.operation {
            Operation::AssignDirector { cutex_session_id } => {
                target.as_ref() == Some(cutex_session_id)
            }
            Operation::RotateDirector {
                successor_cutex_session_id,
            } => target.as_ref() == Some(successor_cutex_session_id),
            Operation::ClearDirector => target.is_none(),
            _ => false,
        };
        ensure!(
            options.yes
                && request.project_id == project
                && same_target
                && request.expected_authority_epoch.is_some()
                && request.expected_project_revision.is_some(),
            "Replay requires --yes and the original fenced request for this project and target"
        );
        return apply_director_change(client, &request);
    }

    let workspace = client.project(&project)?;
    ensure!(
        workspace.project_id == project,
        "Management returned a different project"
    );
    let has_director = workspace.director.is_some();
    let preview = !options.yes && (has_director || target.is_none());
    if preview
        && target.as_ref().is_some_and(|target| {
            workspace
                .agent_operators
                .iter()
                .any(|operator| &operator.grant.operator_cutex_session_id == target)
        })
    {
        return Err(AgentManagementError::Conflict("primary_director_cannot_be_operator").into());
    }
    let operation = match target {
        Some(successor_cutex_session_id) if has_director => Operation::RotateDirector {
            successor_cutex_session_id,
        },
        Some(cutex_session_id) => Operation::AssignDirector { cutex_session_id },
        None => Operation::ClearDirector,
    };
    let request = Request {
        schema: HumanManagementProjectMutationSchema::V1,
        action_id: AgentActionId::new(
            options
                .action_id
                .unwrap_or_else(|| format!("human-director-{}", uuid::Uuid::new_v4())),
        )?,
        project_id: project,
        expected_authority_epoch: Some(options.expected_epoch.unwrap_or(workspace.authority_epoch)),
        expected_project_revision: Some(workspace.project_revision),
        operation,
    };
    if preview {
        return Ok(json!({
            "status": "preview",
            "request": request,
            "currentAuthorityEpoch": workspace.authority_epoch,
            "currentProjectRevision": workspace.project_revision,
            "previousDirector": workspace.director.as_ref().map(|director| json!({
                "sessionId": director.cutex_session_id,
                "name": director.member.as_ref().map(|member| &member.agent.spec.name),
                "roleAfterChange": "member",
            })),
            "operatorGrants": if has_director && matches!(request.operation, Operation::RotateDirector { .. }) {
                "preserved"
            } else {
                "must_be_empty"
            },
            "operatorCount": workspace.agent_operators.len(),
        }));
    }
    apply_director_change(client, &request)
}

fn apply_director_change(
    client: &ManagementControlClient,
    request: &Request,
) -> anyhow::Result<Value> {
    let receipt = client
        .project_mutation(request)
        .map_err(|error| director_error(error, Some(request)))?;
    Ok(json!({"status": "committed", "request": request, "receipt": receipt}))
}

fn start_body(
    project: &str,
    director: &str,
    epoch: u64,
    predecessor: &str,
    handoff_timeout_secs: Option<u64>,
    successor: Value,
) -> Value {
    let successor: serde_json::Map<String, Value> = successor
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(_, value)| !value.is_null())
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let mut body = json!({
        "requestId": format!("cli-rotate-{}", uuid::Uuid::new_v4().simple()),
        "projectId": project,
        "expectedDirectorCutexSessionId": director,
        "expectedAuthorityEpoch": epoch,
        "predecessor": predecessor,
        "successor": successor,
    });
    if let Some(secs) = handoff_timeout_secs {
        body["handoffTimeoutSecs"] = json!(secs);
    }
    body
}

fn follow(client: &ManagementControlClient, id: &str) -> anyhow::Result<()> {
    let mut last = String::new();
    loop {
        let value: Value =
            client.request_with_timeout("GET", &format!("{PATH}/{id}"), None, TIMEOUT)?;
        let rotation = &value["rotation"];
        let line = one_line(rotation);
        if line != last {
            println!("{line}");
            last = line;
        }
        let state = rotation["state"].as_str().unwrap_or_default();
        if matches!(state, "done" | "cancelled" | "failed") {
            print_rotation(rotation);
            return Ok(());
        }
        checked_operation!(RetrySleep, std::thread::sleep(Duration::from_secs(2)));
    }
}

fn one_line(rotation: &Value) -> String {
    let mut line = format!(
        "{} {} {} -> {} [{}]",
        rotation["rotationId"].as_str().unwrap_or("?"),
        rotation["projectId"].as_str().unwrap_or("?"),
        rotation["predecessor"]["name"].as_str().unwrap_or("?"),
        rotation["successorSpec"]["name"].as_str().unwrap_or("?"),
        rotation["state"].as_str().unwrap_or("?"),
    );
    if rotation["state"] == "timeout" {
        line.push_str(" (handoff note missing: rerun with --continue or --cancel)");
    }
    if let Some(error) = rotation["error"]["message"].as_str() {
        line.push_str(&format!(": {error}"));
    }
    line
}

fn print_rotation(rotation: &Value) {
    println!(
        "{}",
        serde_json::to_string_pretty(rotation).unwrap_or_default()
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_body_drops_unset_successor_fields() {
        let body = start_body(
            "p1",
            "cutex.a",
            3,
            "member",
            None,
            json!({"name": "Eva-r2", "profile": null, "model": null, "reasoningEffort": null, "cwd": null}),
        );
        assert_eq!(body["successor"], json!({"name": "Eva-r2"}));
        assert_eq!(body["expectedAuthorityEpoch"], 3);
        assert!(body.get("handoffTimeoutSecs").is_none());
        let request: cutex::management::v2::owner_rotation::StartRequest =
            serde_json::from_value(body).unwrap();
        assert_eq!(request.successor.name.as_deref(), Some("Eva-r2"));
        let with_timeout = start_body("p1", "cutex.a", 3, "archive", Some(120), json!({}));
        assert_eq!(with_timeout["handoffTimeoutSecs"], 120);
    }

    #[test]
    fn one_line_explains_a_timeout() {
        let line = one_line(&json!({
            "rotationId": "rot-1", "projectId": "p1", "state": "timeout",
            "predecessor": {"name": "Eva"}, "successorSpec": {"name": "Eva-r2"},
        }));
        assert!(line.contains("--continue"), "{line}");
    }

    const NOW: &str = "2026-12-16T00:00:00Z";
    const OLD: &str = "cutex.00000000-0000-4000-8000-000000000001";
    const NEXT: &str = "cutex.00000000-0000-4000-8000-000000000002";

    fn workspace(occupied: bool) -> Value {
        let mut project = json!({
            "project_id":"test-project","authority_epoch":8,"project_revision":12,
            "access_role":"human_management","operator_grant_revision":2,"agent_operators":[],
            "presentation":{"display_name":"Project","badge_label":"P","color":"blue","revision":1,"stored":true},
            "active_agents":[],"retired_agents":[]
        });
        if occupied {
            project["director"] = json!({"cutex_session_id":OLD});
        }
        project
    }

    fn receipt(request: &Value) -> Value {
        json!({
            "schema":"cutex/human-management-project-mutation/v1",
            "action_id":request["action_id"],"request_sha256":"a".repeat(64),
            "project_id":"test-project","operation":request["operation"],
            "previous_project_revision":12,"project_revision":13,
            "audit_event":{"event_id":"event","action_id":request["action_id"],"project_id":"test-project",
                "kind":"director_rotated","previous_project_revision":12,"project_revision":13,
                "performed_by_human_management":true,"committed_at":NOW},
            "committed_at":NOW
        })
    }

    fn with_endpoint(
        responses: Vec<(&str, &str, Box<dyn FnOnce(Value) -> (u16, Value) + Send>)>,
        run: impl FnOnce(&ManagementControlClient) -> anyhow::Result<Value>,
    ) -> anyhow::Result<Value> {
        use cutex::http::server::{read_simple_http_request, write_json_response};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let client = ManagementControlClient::test_endpoint(
            format!("http://{}", listener.local_addr().unwrap()),
            "test-root".into(),
        );
        std::thread::scope(|scope| {
            let server = scope.spawn(move || {
                for (method, path, reply) in responses {
                    let deadline = std::time::Instant::now() + Duration::from_secs(6);
                    let mut socket = loop {
                        match listener.accept() {
                            Ok((socket, _)) => break socket,
                            Err(error)
                                if error.kind() == std::io::ErrorKind::WouldBlock
                                    && std::time::Instant::now() < deadline =>
                            {
                                std::thread::sleep(Duration::from_millis(5))
                            }
                            Err(error) => panic!("expected {method} {path}: {error}"),
                        }
                    };
                    socket.set_nonblocking(false).unwrap();
                    socket
                        .set_read_timeout(Some(Duration::from_secs(5)))
                        .unwrap();
                    let request = read_simple_http_request(&mut socket).unwrap();
                    assert_eq!(request.method, method);
                    assert_eq!(request.path, path);
                    assert_eq!(request.headers["authorization"], "Bearer test-root");
                    let body = if request.body.is_empty() {
                        Value::Null
                    } else {
                        serde_json::from_slice(&request.body).unwrap()
                    };
                    let (status, response) = reply(body);
                    write_json_response(
                        &mut socket,
                        status,
                        if status == 200 { "OK" } else { "Conflict" },
                        &response,
                    )
                    .unwrap();
                }
            });
            let result = run(&client);
            server.join().unwrap();
            result
        })
    }

    fn options(yes: bool, expected_epoch: Option<u64>) -> HumanDirectorOptions {
        HumanDirectorOptions {
            yes,
            expected_epoch,
            action_id: Some("director-action".into()),
            replay_request: None,
        }
    }

    fn fixture(
        view: Value,
        target: Option<CutexSessionId>,
        options: HumanDirectorOptions,
        post: Option<(&'static str, Option<&'static str>)>,
    ) -> anyhow::Result<Value> {
        type Reply = Box<dyn FnOnce(Value) -> (u16, Value) + Send>;
        let mut responses: Vec<(_, _, Reply)> = vec![(
            "GET",
            "/v2/agent-management/projects/test-project",
            Box::new(move |_| (200, view)),
        )];
        if let Some((kind, code)) = post {
            let epoch = options.expected_epoch.unwrap_or(8);
            responses.push((
                "POST",
                "/v2/agent-management/project-mutations",
                Box::new(move |body| {
                    assert_eq!(body["operation"]["kind"], kind);
                    assert_eq!(body["expected_authority_epoch"], epoch);
                    assert_eq!(body["expected_project_revision"], 12);
                    assert_eq!(body["action_id"], "director-action");
                    if let Some(code) = code {
                        return (
                            409,
                        json!({"error":{"code":"conflict","message":format!("conflict: {code}")}}),
                        );
                    }
                    (200, receipt(&body))
                }),
            ));
        }
        with_endpoint(responses, |client| {
            change_director(
                client,
                ProjectId::new("test-project").unwrap(),
                target,
                options,
            )
        })
    }

    #[test]
    fn assign_director_resolves_the_name_and_reads_both_fences() {
        let home =
            crate::cli_app::test_home::IsolatedTestHome::new_private("director-cli").unwrap();
        let mut record = cutex::session::model::CutexSessionRecord::new(
            NEXT.into(),
            None,
            cutex::platform::host::current_host_name(),
            home.root().display().to_string(),
            None,
        )
        .unwrap();
        record.display_name_override = Some("Next Director".into());
        let mut store = cutex::session::model::CutexSessionStore::default();
        store.sessions.insert(NEXT.into(), record);
        cutex::session::store::save_cutex_session_store(&store).unwrap();
        let target =
            CutexSessionId::new(super::super::human::resolve_id("Next Director").unwrap()).unwrap();
        let applied = fixture(
            workspace(false),
            Some(target),
            options(false, None),
            Some(("assign_director", None)),
        )
        .unwrap();
        assert_eq!(applied["request"]["operation"]["cutex_session_id"], NEXT);
    }

    #[test]
    fn rotate_and_clear_require_yes_and_preview_the_former_director() {
        for (target, kind) in [
            (Some(CutexSessionId::new(NEXT).unwrap()), "rotate_director"),
            (None, "clear_director"),
        ] {
            let preview =
                fixture(workspace(true), target.clone(), options(false, None), None).unwrap();
            assert_eq!(preview["status"], "preview");
            assert_eq!(preview["previousDirector"]["sessionId"], OLD);
            assert_eq!(preview["previousDirector"]["roleAfterChange"], "member");
            assert_eq!(
                preview["operatorGrants"],
                if target.is_some() {
                    "preserved"
                } else {
                    "must_be_empty"
                }
            );
            let applied = fixture(
                workspace(true),
                target,
                options(true, None),
                Some((kind, None)),
            )
            .unwrap();
            assert_eq!(applied["status"], "committed");
        }
    }

    #[test]
    fn epoch_conflict_and_deputy_refusal_keep_the_server_error_code() {
        for (epoch, code) in [
            (Some(7), "stale_project_authority"),
            (None, "primary_director_cannot_be_operator"),
        ] {
            let error = fixture(
                workspace(true),
                Some(CutexSessionId::new(NEXT).unwrap()),
                options(true, epoch),
                Some(("rotate_director", Some(code))),
            )
            .unwrap_err();
            let envelope = json_process_error(&error).unwrap();
            assert_eq!(envelope["error"]["code"], "conflict");
            assert_eq!(envelope["error"]["message"], format!("conflict: {code}"));
            assert_eq!(envelope["error"]["status"], 409);
        }
    }

    #[test]
    fn replay_resubmits_the_original_operation_and_fences() {
        let workspace =
            crate::cli_app::test_home::IsolatedTestHome::new_private("director-replay").unwrap();
        let project = ProjectId::new("test-project").unwrap();
        let target = CutexSessionId::new(NEXT).unwrap();
        let request = json!({
            "schema":"cutex/human-management-project-mutation/v1",
            "action_id":"original-action","project_id":project,
            "expected_authority_epoch":3,"expected_project_revision":5,
            "operation":{"kind":"assign_director","cutex_session_id":target}
        });
        let path = workspace.root().join("request.json");
        std::fs::write(
            &path,
            serde_json::to_vec(&json!({"request":request})).unwrap(),
        )
        .unwrap();
        let options = HumanDirectorOptions {
            yes: true,
            expected_epoch: None,
            action_id: None,
            replay_request: Some(path),
        };
        let output = with_endpoint(
            vec![(
                "POST",
                "/v2/agent-management/project-mutations",
                Box::new(move |actual| {
                    assert_eq!(actual, request);
                    (200, receipt(&actual))
                }),
            )],
            |client| change_director(client, project, Some(target), options),
        )
        .unwrap();
        assert_eq!(output["receipt"]["action_id"], "original-action");
    }
}

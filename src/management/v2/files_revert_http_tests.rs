use super::tests::{capture_http_response, response_json, safety_http_context};
use super::*;
use crate::app_server::manager::AppServerManagedRuntimeStatus;
use std::collections::HashMap;
use std::sync::{Mutex, mpsc};

const SESSION: &str = "cutex.file-revert-http";
const THREAD: &str = "native-file-revert-http";
const OTHER_SESSION: &str = "cutex.other-file-revert-http";
const OTHER_THREAD: &str = "native-other-file-revert-http";
const SHARED_SESSION: &str = "cutex.shared-file-revert-http";
const SHARED_THREAD: &str = "native-shared-file-revert-http";
type Barrier = (mpsc::Sender<()>, mpsc::Receiver<()>);
static REVERT_READ: Mutex<Option<Barrier>> = Mutex::new(None);

fn fixture_thread(session: &str) -> &'static str {
    match session {
        SESSION => THREAD,
        OTHER_SESSION => OTHER_THREAD,
        SHARED_SESSION => SHARED_THREAD,
        _ => panic!("unexpected fixture session {session}"),
    }
}

fn fixture_forward(session: &str, message: Value) -> Result<Value, ManagementNativeForwardError> {
    let thread = fixture_thread(session);
    let method = message["method"].as_str().unwrap();
    let item = json!({"id":"change","type":"fileChange","status":"completed",
        "changes":[{"path":"added.txt","kind":{"type":"add"},"diff":"contents\n"}]});
    let result = match method {
        "turn/start" => {
            // The real Native forwarder reserves this same lane around RPC.
            let lane = super::super::user_input::session_input_lock(session).unwrap();
            let _reservation = lane.reserve().unwrap();
            let home = std::path::PathBuf::from(crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").unwrap());
            if session == SESSION {
                assert!(!home.join("workspace/added.txt").exists(), "Native started before revert applied");
            }
            json!({"turn":{"id":"new-turn","status":"inProgress","items":[]}})
        }
        "thread/turns/list" | "thread/items/list" | "thread/read" => {
            let barrier = if session == SESSION {
                REVERT_READ.lock().unwrap().take()
            } else {
                None
            };
            if let Some((entered, release)) = barrier {
                entered.send(()).unwrap();
                release.recv_timeout(Duration::from_secs(20)).expect("release file revert");
            }
            match method {
                "thread/turns/list" => json!({"data":[{"id":"old-turn","status":"completed","items":[]}],"nextCursor":null}),
                "thread/items/list" => json!({"data":[{"turnId":"old-turn","item":item}],"nextCursor":null}),
                _ => json!({"thread":{"id":thread,"turns":[{"id":"old-turn","status":"completed","items":[item]}]}}),
            }
        }
        _ => panic!("unexpected fixture call {method}"),
    };
    Ok(json!({"id":message["id"],"result":result}))
}

fn send(context: ManagementRequestContext, session: &str, route: &str, body: Value) -> String {
    const FIXTURE_ROOT: &str = "owner-fixture";
    let request = SimpleHttpRequest {
        method: "POST".into(),
        path: format!("/v2/sessions/{session}/{route}/requests"),
        headers: HashMap::from([("authorization".into(), format!("Bearer {FIXTURE_ROOT}"))]),
        body: serde_json::to_vec(&body).unwrap(),
    };
    capture_http_response(|stream| handle_v2_request(stream, &request, Some(FIXTURE_ROOT), Some(FIXTURE_ROOT), context))
}

#[test]
fn http_file_revert_holds_turn_start_until_files_are_applied() {
    if crate::test_support::test_runs_in_private_home(
        "management::v2::server::files_revert_http_tests::http_file_revert_holds_turn_start_until_files_are_applied",
    ) { return; }

    let home = std::path::PathBuf::from(crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").unwrap());
    let workspace = home.join("workspace");
    let other_workspace = home.join("other-workspace");
    for path in [&workspace, &other_workspace] {
        std::fs::create_dir(path).unwrap();
        std::fs::write(path.join("added.txt"), "contents\n").unwrap();
    }
    let mut store = crate::session::store::load_cutex_session_store().unwrap();
    for (session, path) in [(SESSION, &workspace), (OTHER_SESSION, &other_workspace), (SHARED_SESSION, &workspace)] {
        let mut row = crate::session::model::CutexSessionRecord::from_codex_session_id(fixture_thread(session)).unwrap();
        row.cutex_session_id = session.into();
        row.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        row.cwd = path.display().to_string();
        row.runtime_generation = 7;
        store.sessions.insert(session.into(), row);
    }
    crate::session::store::save_cutex_session_store(&store).unwrap();

    let mut context = safety_http_context();
    context.forward_native_request = fixture_forward;
    context.load_runtime_status = |id| Ok(Some(AppServerManagedRuntimeStatus {
        cutex_session_id: id.into(), thread_id: fixture_thread(id).into(), runtime_generation: 7, connected: true,
        active_turn_id: None, active_turn_observed_at: None, background_work: None, claude_diagnostics: None,
        thread_status: None, thread_status_observed_at: None, thread_settings: None, thread_settings_source: None,
        thread_settings_complete: false, thread_settings_observed_at: None, runtime_workspace_roots: None,
        instruction_sources: None, resume_snapshot_observed_at: None, same_service_context_v1: false,
        work: Default::default(),
        event_method_counts: HashMap::new(), initialized_user_agent: None, last_event_at: None, last_error: None,
    }));
    let preview_digest = |session| {
        let response = send(context, session, "cutex", json!({"requestId":"preview","method":"cutex/session/files/revert",
            "params":{"turnId":"old-turn","dryRun":true}}));
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let preview = response_json(&response);
        assert_eq!(preview["cutex"]["result"]["applicable"], true, "{preview}");
        preview["cutex"]["result"]["planDigest"].clone()
    };
    let digest = preview_digest(SESSION);
    let other_digest = preview_digest(OTHER_SESSION);
    let shared_digest = preview_digest(SHARED_SESSION);
    let apply = |session, digest: &Value| send(context, session, "cutex", json!({
        "requestId":"apply","method":"cutex/session/files/revert",
        "params":{"turnId":"old-turn","dryRun":false,"expectedPlanDigest":digest}}));
    let start_turn = |session| send(context, session, "app-server", json!({"requestId":"start","native":{"message":{
        "id":"native-start","method":"turn/start","params":{"threadId":fixture_thread(session),"input":[{"type":"text","text":"go","text_elements":[]}]}
    }}}));

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    *REVERT_READ.lock().unwrap() = Some((entered_tx, release_rx));
    std::thread::scope(|threads| {
        let revert = threads.spawn(|| apply(SESSION, &digest));
        entered_rx.recv_timeout(Duration::from_secs(10)).expect("revert reached native history");
        let (other_tx, other_rx) = mpsc::channel();
        let other_digest = &other_digest;
        let shared_digest = &shared_digest;
        threads.spawn(move || {
            let unrelated = apply(OTHER_SESSION, other_digest);
            let overlapping = apply(SHARED_SESSION, shared_digest);
            let other_start = start_turn(OTHER_SESSION);
            other_tx.send((unrelated, overlapping, other_start)).unwrap();
        });
        let competing = other_rx.recv_timeout(Duration::from_secs(5));
        let other_unchanged = std::fs::read_to_string(other_workspace.join("added.txt"));

        let start = threads.spawn(|| start_turn(SESSION));
        let lane = super::super::user_input::session_input_lock(SESSION).unwrap();
        let until = Instant::now() + Duration::from_secs(5);
        while lane.snapshot().unwrap().waiting == 0 && !start.is_finished() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(10));
        }
        let queued = lane.snapshot().unwrap().waiting == 1 && workspace.join("added.txt").exists();
        release_tx.send(()).unwrap();
        let reverted = revert.join().unwrap();
        let started = start.join().unwrap();
        let (unrelated, overlapping, other_start) = competing.expect("other sessions finished while revert history was paused");
        for response in [unrelated, overlapping] {
            assert!(response.starts_with("HTTP/1.1 409"), "{response}");
            let body = response_json(&response);
            assert_eq!(body["error"]["code"], "revert_busy", "{response}");
            assert_eq!(body["error"]["retryable"], true);
            assert_eq!(body["error"]["details"]["started"], false);
        }
        assert_eq!(other_unchanged.unwrap(), "contents\n");
        assert!(other_start.starts_with("HTTP/1.1 200"), "{other_start}");
        assert!(queued, "start did not queue behind HTTP revert: {started}");
        assert!(reverted.starts_with("HTTP/1.1 200") && response_json(&reverted)["cutex"]["result"]["applied"] == true, "{reverted}");
        assert!(started.starts_with("HTTP/1.1 200"), "{started}");
        assert_eq!(response_json(&started)["native"]["message"]["result"]["turn"]["id"], "new-turn", "{started}");
    });

    let stale = apply(SHARED_SESSION, &shared_digest);
    assert!(stale.starts_with("HTTP/1.1 409"), "{stale}");
    assert_eq!(response_json(&stale)["error"]["code"], "plan_changed", "{stale}");

    let retried = apply(OTHER_SESSION, &other_digest);
    assert!(retried.starts_with("HTTP/1.1 200"), "{retried}");
    assert_eq!(response_json(&retried)["cutex"]["result"]["applied"], true);
    assert!(!other_workspace.join("added.txt").exists());
}

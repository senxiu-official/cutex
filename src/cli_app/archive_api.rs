//! CLI adapters for the shared archive routes (same session input lane).
use cutex::agent_management::*;
use cutex::management::control_plane::HumanManagementPrincipal;
use cutex::management::v2::archive::api::OwnerRequest;

pub(crate) fn ensure_input_allowed(id: &str) -> anyhow::Result<()> {
    let id = id.trim();
    anyhow::ensure!(!id.is_empty(), "archive_state_unavailable");
    // The resolver gives an exact map key priority, even for a retired row.
    // Native IDs and names still need the original cross-session resolution.
    let sessions;
    let direct = cutex::session::store::session_row_by_key(id)?;
    let record = if let Some(record) = direct.as_deref() {
        record
    } else {
        sessions = cutex::session::store::load_cutex_session_store_shared()?;
        let key = cutex::session::service::cutex_session_key_for_user_id_including_retired(&sessions, id)
            .ok_or_else(|| anyhow::anyhow!("archive_state_unavailable"))?;
        sessions.sessions.get(&key).ok_or_else(|| anyhow::anyhow!("archive_state_unavailable"))?
    };
    cutex::agent_management::ensure_agent_not_permanently_retired(record)?;
    anyhow::ensure!(!record.is_retired(),"restore_the_archived_agent_first");
    Ok(())
}

pub(crate) fn owner(principal: &HumanManagementPrincipal, request: OwnerRequest) -> Result<serde_json::Value, AgentManagementError> {
    match request {
        OwnerRequest::Review(request) => {
            let path = cutex::session::store::cutex_sessions_path().map_err(|_| AgentManagementError::PersistenceUnavailable)?;
            let result = super::super::management_context::management_agent_provider()?
                .review_permanent_agent_retirement(principal, &path, &request)?;
            serde_json::to_value(result).map_err(|_| AgentManagementError::InvalidStore)
        }
        OwnerRequest::Execute(request) => {
            let result = super::super::management_context::permanently_retire_agent(principal,&request)?;
            serde_json::to_value(result).map_err(|_| AgentManagementError::InvalidStore)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cutex::session::model::{CutexSessionRecord,CutexSessionStore};
    use cutex::management::v2::user_input::*;

    #[test]
    fn permanent_retirement_retries_owner_notify_cleanup_after_config_contention() {
        use cutex::config::{paths::config_path, store::{load_codez_config_checked, save_codez_config}};
        use cutex::management::v2::archive::api::{REVIEW, EXECUTE};
        use serde_json::{Value, json};
        use std::{io::{Read, Write}, net::{TcpListener, TcpStream}, time::Duration};

        let post = |path: &str, body: Value| {
            const TOKEN: &str = "isolated-retirement-test";
            let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
            let addr = listener.local_addr().unwrap();
            let body = body.to_string();
            let request = format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAuthorization: Bearer {TOKEN}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len());
            let client = std::thread::spawn(move || {
                let mut stream = TcpStream::connect(addr).unwrap();
                stream.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
                stream.write_all(request.as_bytes()).unwrap();
                let mut response = String::new();
                stream.read_to_string(&mut response).unwrap();
                response
            });
            let (mut stream, _) = listener.accept().unwrap();
            cutex::management::server::handle_management_request(&mut stream, None, Some(TOKEN),
                crate::cli_app::management_context::management_request_context()).unwrap();
            drop(stream);
            let response = client.join().unwrap();
            let (headers, content) = response.split_once("\r\n\r\n").unwrap();
            assert_eq!(headers.split_whitespace().nth(1), Some("200"), "{response}");
            serde_json::from_str::<Value>(content).unwrap()
        };

        let _home = crate::cli_app::test_home::IsolatedTestHome::new_private("permanent-notify-cleanup").unwrap();
        let id = "cutex.notify-retirement";
        let kept = "cutex.notify-kept";
        let mut record = CutexSessionRecord::new(id.into(), Some(uuid::Uuid::new_v4().to_string()),
            cutex::platform::host::current_host_name(), "cwd".into(), None).unwrap();
        record.agent_enabled = true;
        record.registration_class = cutex::agent_bus::model::AgentRegistrationClass::Persistent;
        record.formal_agent_name = Some("Notify Retirement".into());
        let mut sessions = CutexSessionStore::default();
        sessions.sessions.insert(id.into(), record);
        cutex::session::store::save_cutex_session_store(&sessions).unwrap();

        // Production retirement verifies the exact roster. Give it an empty,
        // private loopback Bus rather than relying on a live service or bypass.
        let bus = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = bus.local_addr().unwrap().port();
        assert!(![24270, 24260, 25370, 25360].contains(&port));
        bus.set_nonblocking(true).unwrap();
        let (stop_bus, stopped) = std::sync::mpsc::channel::<()>();
        let worker = std::thread::spawn(move || loop {
            match bus.accept() {
                Ok((mut stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                    let request = cutex::http::server::read_simple_http_request(&mut stream).unwrap();
                    assert_eq!(request.method, "GET");
                    assert_eq!(request.path, "/api/agents");
                    assert_eq!(request.headers.get("authorization").map(String::as_str), Some("Bearer retirement-test-bus"));
                    stream.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n[]").unwrap();
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if stopped.recv_timeout(Duration::from_millis(10)) != Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
                        break;
                    }
                }
                Err(error) => panic!("private Bus fixture: {error}"),
            }
        });

        let mut config = load_codez_config_checked().unwrap();
        config.agent_bus_enabled = true;
        config.agent_bus_port = Some(port);
        config.agent_bus_token = Some("retirement-test-bus".into());
        config.owner_notify.allowed_agents.extend([id.into(), kept.into()]);
        config.owner_notify.agent_overrides.insert(id.into(), "force".into());
        config.owner_notify.agent_overrides.insert(kept.into(), "mute".into());
        config.owner_notify.rate_limit.per_hour = 120;
        save_codez_config(&config).unwrap();
        let id_value = cutex::role_revision::CutexSessionId::new(id).unwrap();
        let review: PermanentAgentRetirementReview = serde_json::from_value(post(REVIEW, json!({"cutex_session_id": id}))).unwrap();
        let request = PermanentAgentRetirementRequest {
            action_id: AgentActionId::new("permanent-notify-cleanup").unwrap(),
            cutex_session_id: id_value,
            confirmed_name: review.formal_name,
            confirmation_token: review.confirmation_token,
            expected_revision: review.revision,
        };

        let path = config_path().unwrap();
        let lock = std::fs::OpenOptions::new().read(true).write(true).open(path.with_extension("json.lock")).unwrap();
        fs2::FileExt::lock_exclusive(&lock).unwrap();
        let receipt: AgentArchiveReceipt = serde_json::from_value(post(EXECUTE, serde_json::to_value(request).unwrap())).unwrap();
        assert_eq!(receipt.stage, AgentArchiveStage::Committed, "{:?}", receipt.error);
        assert_eq!(load_codez_config_checked().unwrap().owner_notify, config.owner_notify);
        fs2::FileExt::unlock(&lock).unwrap();

        crate::cli_app::owner_admission::sweep_launch_claims_once();
        let current = load_codez_config_checked().unwrap().owner_notify;
        assert!(!current.allowed_agents.contains(id));
        assert!(!current.agent_overrides.contains_key(id));
        assert!(current.allowed_agents.contains(kept));
        assert_eq!(current.agent_overrides[kept], "mute");
        assert_eq!(current.rate_limit.per_hour, 120);
        assert_eq!(current.agent_settings_revision, 1);
        assert!(cutex::session::store::shared_session_row(id).unwrap().unwrap().is_retired());

        let written = std::fs::read(&path).unwrap();
        fs2::FileExt::lock_exclusive(&lock).unwrap();
        cutex::config::owner_notify::forget_deleted_agent(id).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), written);
        drop(stop_bus);
        worker.join().unwrap();
    }

    #[test]
    fn r264_permanent_active_projection_blocks_real_submit_and_steer_before_io() {
        let _home=crate::cli_app::test_home::IsolatedTestHome::new_private("r264-input-gate").unwrap();
        let mut record=CutexSessionRecord::new("cutex.input-gate".into(),Some("original-thread".into()),
            cutex::platform::host::current_host_name(),"cwd".into(),None).unwrap();
        record.agent_enabled=true;record.registration_class=cutex::agent_bus::model::AgentRegistrationClass::Persistent;
        record.formal_agent_name=Some("Input Gate".into());
        let mut sessions=CutexSessionStore::default();sessions.sessions.insert(record.cutex_session_id.clone(),record.clone());
        cutex::session::store::save_cutex_session_store(&sessions).unwrap();
        let provider=AgentManagementProvider::open_default().unwrap();
        let mut authority=provider.store().snapshot().unwrap();
        let receipt:AgentArchiveReceipt=serde_json::from_value(serde_json::json!({
            "request":{"action_id":"input-gate-retire","reason":null,"review":{"cutex_session_id":record.cutex_session_id,"formal_name":"Input Gate","operation":"permanent_retire","revision":record.durable_revision(),"runtime_generation":record.runtime_generation}},
            "request_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "stage":"permanent_retirement_committed","result":record,"error":null,"committed_at":"2026-10-26T00:00:00Z","archiveKind":"permanent","restorable":false
        })).unwrap();
        authority.agent_archive_audit.insert("input-gate-retire/permanent".into(),receipt);
        let authority_path=cutex::config::paths::runtime_dir().unwrap().join("agent-management/v1/agent-management-v1.json");
        std::fs::write(&authority_path,serde_json::to_vec(&authority).unwrap()).unwrap();
        assert!(ensure_input_allowed(&record.cutex_session_id).is_err(),"missing authority lock must fail closed");
        std::fs::write(authority_path.with_file_name("agent-management-v1.lock"),b"").unwrap();
        assert_eq!(provider.store().snapshot().unwrap().agent_archive_audit.len(),1);
        // The authoritative tombstone is durable while session projection remains active.
        let command=UserInputSubmitCommand { management_request_id:"input-gate".into(),cutex_session_id:record.cutex_session_id.clone(),thread_id:"original-thread".into(),
            params:UserInputSubmitParams {interrupt_send:None,client_user_message_id:"input-gate-message".into(),origin:UserInputOrigin {kind:UserInputOriginKind::Backend,client_id:"test".into()},
                strategy:UserInputStrategy::Auto,input:vec![serde_json::json!({"type":"text","text":"must not send"})],expected_turn_id:None,join_delegation:None} };
        let submit=crate::cli_app::app_server_user_input::submit_v2(command.clone()).unwrap_err();
        assert_eq!(submit.code,"archive_blocks_input");assert!(!submit.outcome_unknown);
        let steer=crate::cli_app::app_server_user_input::steer_queued_v2(&command,false,&serde_json::Value::Null).unwrap_err();
        assert_eq!(steer.code,"archive_blocks_input");
        assert_eq!(cutex::session::store::load_cutex_session_store().unwrap().sessions[&record.cutex_session_id].app_server_thread_id(),Some("original-thread"));
    }
}

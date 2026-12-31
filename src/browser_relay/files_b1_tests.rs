use super::*;
use crate::browser_relay::state::{Binding, DesktopIdentity};
use crate::management::{
    client_tokens::ClientTokenStore,
    users::{UserStore, OWNER},
    v2::file_transfer_http_tests::{exchange_with, sessions, transfer_context, PrivateInstance},
};
use sha2::{Digest, Sha256};

const SESSION: &str = "cutex.transfer-visible";
const GUEST: &str = "b1-guest";
const BLOCK_BYTES: usize = 4 * 1024 * 1024;

#[test]
fn browser_files_b1_paired_device_reads_real_chunks_and_lists_only_current_downloads() {
    let _lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    sessions(&instance);
    let users = UserStore::open_default().unwrap();
    users.snapshot().unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let paired = |name: &str| {
        let (token, _) = tokens
            .issue_device(name, "Synthetic fixture", "other")
            .unwrap();
        users
            .bind_token(&token.token_id, Some(OWNER), "root")
            .unwrap();
        token
    };
    let desktop = paired("files-b1-device");
    let other_desktop = paired("files-b1-other");
    let identity = DesktopIdentity {
        id: format!("client:{}", desktop.token_id),
        valid: Arc::new(|| Ok(true)),
    };
    let device = format!("b1-{}", uuid::Uuid::new_v4().simple());
    let relay = super::super::relay();
    let reg = relay
        .register(
            identity.clone(),
            Registration {
                device_id: device.clone(),
                host_id: "local".into(),
                executor: "inApp".into(),
                provider_id: "browser".into(),
                capabilities: vec![files::CAPABILITY.into()],
            },
            10_000,
            30_000,
        )
        .unwrap();
    let binding = Binding {
        identity: &identity,
        device_id: &device,
        generation: reg["connectionGeneration"].as_str().unwrap(),
        key: reg["connectionKey"].as_str().unwrap(),
    };
    let stream = relay.attach(&binding, None).unwrap();
    stream.receiver.recv().unwrap();
    let lease = relay
        .grant_checked(
            &binding,
            GrantRequest {
                device_id: device.clone(),
                guest_id: GUEST.into(),
                cutex_session_id: SESSION.into(),
                title: "Synthetic page".into(),
                url: "http://localhost/".into(),
                source: GrantSource::Owner {},
            },
            "Synthetic agent".into(),
        )
        .unwrap();
    let lease_id = lease.lease_id;
    relay.activate(&binding, &lease_id).unwrap();
    {
        let mut state = relay.state.lock().unwrap();
        let lease = state.leases.get_mut(&lease_id).unwrap();
        lease.page_generation = Some(7);
        lease.refs.insert("control".into());
    }

    let send = |key: &str, turn: &str, tool: &str, mut args: Value| {
        let agent = AgentContext {
            session: SESSION.into(),
            runtime: "fixture-runtime".into(),
            thread: "fixture-thread".into(),
            generation: 1,
            turn: turn.into(),
            credential_identity: "agent:fixture".into(),
        };
        args["title"] = json!("Synthetic browser operation");
        args["guestId"] = json!(GUEST);
        let request = AgentCommand {
            request_id: key.into(),
            tool: tool.into(),
            arguments: args,
        };
        let mut plan = relay.plan(&agent, &request).unwrap();
        if plan.operation["mode"] == "set" {
            files::resolve(&mut plan.operation, |reference| {
                crate::management::v2::file_data::resolve_browser_file(&agent, reference)
            })
            .unwrap();
        }
        relay
            .enqueue(Admission {
                key: key.into(),
                request_id: key.into(),
                digest: crate::approvals::request_digest(&plan.operation),
                authority: Authority {
                    agent,
                    actor: None,
                    current: Arc::new(|| true),
                    identity_current: Arc::new(|| true),
                },
                plan,
                title: "Synthetic browser operation".into(),
                deadline: Instant::now() + COMMAND_TIMEOUT,
                purpose: "agent",
                claim: None,
            })
            .unwrap();
        let marker = stream
            .receiver
            .recv_timeout(Duration::from_secs(2))
            .unwrap();
        relay.prepare_frame(&binding, &marker).unwrap().unwrap()
    };
    let finish = |frame: &Value, result: Value| {
        let result = serde_json::from_value(json!({"dispatchSeq":frame["dispatchSeq"],
            "target":frame["target"],"operationKind":frame["operation"]["kind"],"status":"succeeded","result":result})).unwrap();
        let key = frame["requestId"].as_str().unwrap();
        relay.accept_result(&binding, key, result).unwrap();
        let receipt = relay.receipt(key).unwrap();
        assert_eq!(receipt.status, Status::Succeeded, "{:?}", receipt.code);
        receipt.content.unwrap()
    };
    let exchange = |token: &str, method: &str, path: &str, body, kind: &str, headers: &str| {
        exchange_with(
            transfer_context(),
            method,
            path,
            Some(token),
            body,
            kind,
            headers,
        )
    };
    let control = |method: &str, path: &str, body: Value, headers: &str| {
        let (status, _, bytes) = exchange(
            &desktop.token,
            method,
            path,
            serde_json::to_vec(&body).unwrap(),
            "application/json",
            headers,
        );
        (status, serde_json::from_slice::<Value>(&bytes).unwrap())
    };
    let import = |key: &str, turn: &str, download_id: &str, data: &[u8]| {
        let frame = send(
            key,
            turn,
            "browser_act",
            json!({"action":{"kind":"click","ref":"control"}}),
        );
        let digest = format!("{:x}", Sha256::digest(data));
        let (status, transfer) = control(
            "POST",
            "/v2/file-transfers",
            json!({
                "requestId":format!("import-{key}"),"target":{"kind":"session-attachment","sessionId":SESSION},
                "name":"download.bin","bytes":data.len(),"mediaType":"application/octet-stream","sha256":digest,
                "browserImport":{"guestId":GUEST,"leaseId":lease_id,"requestId":key,"downloadId":download_id}
            }),
            "",
        );
        assert_eq!(status, 201, "{transfer}");
        let transfer = transfer["transferId"].as_str().unwrap();
        for (index, chunk) in data.chunks(BLOCK_BYTES).enumerate() {
            let path = format!("/v2/file-transfers/{transfer}/chunks/{index}");
            let headers = format!("X-Cutex-Chunk-SHA256: {:x}\r\n", Sha256::digest(chunk));
            let (status, _, bytes) = exchange(
                &desktop.token,
                "PUT",
                &path,
                chunk.to_vec(),
                "application/octet-stream",
                &headers,
            );
            assert_eq!(status, 200, "{}", String::from_utf8_lossy(&bytes));
        }
        let (status, done) = control(
            "POST",
            &format!("/v2/file-transfers/{transfer}/commit"),
            json!({}),
            "",
        );
        assert_eq!(status, 200, "{done}");
        finish(&frame, json!({"kind":"tab.act","pageGeneration":7}));
        let attachment = &done["attachment"];
        (
            attachment["fileId"].as_str().unwrap().to_owned(),
            json!({
                "downloadId":download_id,"state":"completed","name":attachment["name"],"receivedBytes":data.len(),
                "file":{"fileRef":attachment["ref"],"name":attachment["name"],"bytes":data.len(),"sha256":digest}
            }),
        )
    };
    let (_, old) = import("old-input", "turn-1", &"a".repeat(32), b"old data");
    let data = [vec![b'a'; BLOCK_BYTES], b"tail".to_vec()].concat();
    let (file_id, current) = import("new-input", "turn-2", &"b".repeat(32), &data);
    let files = |key: &str, args| send(key, "turn-2", files::TOOL, args);
    let preflight = files(
        "check-current",
        json!({"mode":"set","checkOnly":true,"ref":"control","fileRefs":[current["file"]["fileRef"]]}),
    );
    let preflight_headers = format!(
        "X-Cutex-Browser-Request-Id: check-current\r\nX-Cutex-Browser-Lease-Id: {lease_id}\r\n"
    );
    let metadata_path = format!("/v2/sessions/{SESSION}/file-attachments/{file_id}");
    let metadata = |token, path, headers| {
        let (status, _, bytes) = exchange(token, "GET", path, Vec::new(), "application/json", headers);
        (status, serde_json::from_slice::<Value>(&bytes).unwrap())
    };
    let (status, file) = metadata(&desktop.token, &metadata_path, &preflight_headers);
    assert_eq!(status, 200, "{file}");
    assert_eq!(file["ref"], current["file"]["fileRef"]);
    assert_eq!(file["sha256"], current["file"]["sha256"]);
    assert_eq!(metadata(&other_desktop.token, &metadata_path, &preflight_headers).0, 404);
    assert_eq!(metadata(&desktop.token, &metadata_path, "X-Cutex-Browser-Request-Id: check-current\r\n").0, 400);
    let old_id = old["file"]["fileRef"].as_str().unwrap().strip_prefix("cutex:file/").unwrap();
    let old_path = format!("/v2/sessions/{SESSION}/file-attachments/{old_id}");
    assert_eq!(metadata(&desktop.token, &old_path, &preflight_headers).0, 404);
    let download_path = "/v2/file-downloads";
    let download_input = json!({"requestId":"scoped-download",
        "target":{"kind":"session-attachment","sessionId":SESSION,"fileId":file_id}});
    assert_eq!(control("POST", download_path, download_input.clone(), &preflight_headers).0, 404);
    finish(
        &preflight,
        json!({"kind":files::KIND,"mode":"set","multiple":false,"count":1,"selected":false}),
    );
    assert_eq!(metadata(&desktop.token, &metadata_path, &preflight_headers).0, 404);

    let selection = files(
        "set-current",
        json!({"mode":"set","ref":"control","fileRefs":[current["file"]["fileRef"]]}),
    );
    let headers = format!(
        "X-Cutex-Browser-Request-Id: set-current\r\nX-Cutex-Browser-Lease-Id: {lease_id}\r\n"
    );
    let (status, lease) = control(
        "POST",
        download_path,
        download_input,
        &headers,
    );
    assert_eq!(status, 201, "{lease}");
    let download = lease["downloadId"].as_str().unwrap();
    for (index, expected) in data.chunks(BLOCK_BYTES).enumerate() {
        let path = format!("{download_path}/{download}/chunks/{index}");
        let (status, response_headers, bytes) = exchange(
            &desktop.token,
            "GET",
            &path,
            Vec::new(),
            "application/octet-stream",
            &headers,
        );
        assert_eq!(status, 200);
        assert_eq!(bytes, expected);
        assert!(response_headers.contains(&format!(
            "X-Cutex-Chunk-SHA256: {:x}",
            Sha256::digest(expected)
        )));
        assert_eq!(
            exchange(
                &desktop.token,
                "GET",
                &path,
                Vec::new(),
                "application/octet-stream",
                ""
            )
            .0,
            404
        );
        assert_eq!(
            exchange(
                &other_desktop.token,
                "GET",
                &path,
                Vec::new(),
                "application/octet-stream",
                &headers
            )
            .0,
            404
        );
    }
    finish(
        &selection,
        json!({"kind":files::KIND,"mode":"set","multiple":false,"count":1,"selected":true}),
    );
    let path = format!("{download_path}/{download}/chunks/0");
    assert_eq!(
        exchange(
            &desktop.token,
            "GET",
            &path,
            Vec::new(),
            "application/octet-stream",
            &headers
        )
        .0,
        404
    );

    let list = files("list-current", json!({"mode":"downloads"}));
    let content = finish(
        &list,
        json!({"kind":files::KIND,"mode":"downloads","downloads":[old,current]}),
    );
    let body = |mcp: &Value| {
        serde_json::from_str::<Value>(mcp["content"][0]["text"].as_str().unwrap()).unwrap()
    };
    assert_eq!(body(&content.value)["downloads"], json!([current]));
    let (status, deleted) = control(
        "DELETE",
        &format!("/v2/sessions/{SESSION}/file-attachments/{file_id}"),
        json!({"requestId":"remove-current","sha256":current["file"]["sha256"],"confirmation":file_id}),
        "",
    );
    assert_eq!(status, 200, "{deleted}");
    let mut delivery = (*content.value).clone();
    relay
        .check_file_delivery("list-current", Some(&mut delivery))
        .unwrap();
    assert_eq!(body(&delivery)["downloads"], json!([]));
    let cancel_id = "c".repeat(32);
    let cancel = files(
        "cancel-current",
        json!({"mode":"cancelDownload","downloadId":cancel_id}),
    );
    let cancelled =
        json!({"downloadId":cancel_id,"name":"pending.bin","receivedBytes":0,"state":"cancelled"});
    let content = finish(
        &cancel,
        json!({"kind":files::KIND,"mode":"cancelDownload","downloads":[old,current,cancelled]}),
    );
    assert_eq!(body(&content.value)["downloads"], json!([cancelled]));
}

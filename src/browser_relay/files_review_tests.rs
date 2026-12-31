use super::*;
use crate::artifacts::{
    raw::SourceStamp,
    store::{ArtifactStore, Content},
    Producer, Scope,
};
use crate::browser_relay::state::DesktopIdentity;
use crate::management::{
    client_tokens::ClientTokenStore,
    users::{UserStore, OWNER},
    v2::file_transfer_http_tests::{exchange_with, sessions, transfer_context, PrivateInstance},
};
use base64::{engine::general_purpose::STANDARD, Engine};
use sha2::{Digest, Sha256};

const BLOCK: usize = 4 * 1024 * 1024;

#[test]
fn browser_files_p3_exact_artifact_content_requires_both_headers() {
    browser_artifact_transfer(8192, false);
}

#[test]
#[ignore = "isolated 1 GiB loopback transfer paced at 100 Mbps"]
fn browser_files_b3_one_gib_paced_transfer_and_expiry() {
    browser_artifact_transfer(1 << 30, true);
}

fn browser_artifact_transfer(size: usize, paced: bool) {
    const SESSION: &str = "cutex.transfer-visible";
    const GUEST: &str = "artifact-input";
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
    let desktop = paired("file-review-device");
    let other = paired("file-review-other");
    let identity = DesktopIdentity {
        id: format!("client:{}", desktop.token_id),
        valid: Arc::new(|| Ok(true)),
    };
    let device = format!("file-review-{}", uuid::Uuid::new_v4().simple());
    let relay = super::super::relay();
    let registration = relay
        .register(
            identity.clone(),
            Registration {
                device_id: device.clone(),
                host_id: "local".into(),
                provider_id: "browser".into(),
                executor: "inApp".into(),
                capabilities: vec![files::CAPABILITY.into(), files::TRANSFER_DEADLINE.into()],
            },
            10000,
            30000,
        )
        .unwrap();
    let binding = Binding {
        identity: &identity,
        device_id: &device,
        generation: registration["connectionGeneration"].as_str().unwrap(),
        key: registration["connectionKey"].as_str().unwrap(),
    };
    let device_stream = relay.attach(&binding, None).unwrap();
    device_stream.receiver.recv().unwrap();
    let lease = relay
        .grant_checked(
            &binding,
            GrantRequest {
                device_id: device.clone(),
                guest_id: GUEST.into(),
                cutex_session_id: SESSION.into(),
                title: "Private file fixture".into(),
                url: "http://localhost/".into(),
                source: GrantSource::Owner {},
            },
            "Synthetic reader".into(),
        )
        .unwrap();
    relay.activate(&binding, &lease.lease_id).unwrap();
    {
        let mut state = relay.state.lock().unwrap();
        let target = state.leases.get_mut(&lease.lease_id).unwrap();
        target.page_generation = Some(7);
        target.refs.insert("input".into());
    }

    struct SourceDir(std::path::PathBuf);
    impl Drop for SourceDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let dir =
        SourceDir(std::env::temp_dir().join(format!("scoped-artifact-{}", uuid::Uuid::new_v4())));
    std::fs::create_dir(&dir.0).unwrap();
    let path = dir.0.join("界".repeat(85));
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    file.set_len(size as u64).unwrap();
    let stamp = SourceStamp::of(&file).unwrap();
    drop(file);
    let zeros = vec![0; BLOCK.min(size)];
    let mut digest = Sha256::new();
    for offset in (0..size).step_by(BLOCK) {
        digest.update(&zeros[..(size - offset).min(BLOCK)]);
    }
    let sha = format!("{:x}", digest.finalize());
    let scope = Scope::session(SESSION);
    let mut artifact =
        crate::artifacts::store::tests::blob(&scope, "private-fixture", "", Producer::owner());
    artifact.media_type = "application/octet-stream".into();
    let canonical = crate::artifacts::paths::strip_verbatim(path.canonicalize().unwrap());
    artifact.source_path = canonical.to_str().unwrap().into();
    artifact.source_mtime_ms = Some((stamp.modified_ns / 1_000_000) as i64);
    artifact.content = Content::External {
        sha256: Some(sha.clone()),
        bytes: size as u64,
        source_stamp: Some(stamp),
    };
    let version = ArtifactStore::open_default()
        .unwrap()
        .publish(artifact, u64::MAX, chrono::Utc::now())
        .unwrap();
    let id = version.artifact.artifact_id;
    let base = format!("/v2/artifact-store/{id}/versions/1/content");

    let request_id = format!("select-{}", uuid::Uuid::new_v4().simple());
    let context = AgentContext {
        session: SESSION.into(),
        runtime: "fixture-runtime".into(),
        thread: "fixture-thread".into(),
        generation: 1,
        turn: "turn".into(),
        credential_identity: "agent:fixture".into(),
    };
    let input = AgentCommand {
        request_id: request_id.clone(),
        tool: files::TOOL.into(),
        arguments: json!({
            "title":"Select fixture","guestId":GUEST,"mode":"set","ref":"input",
            "fileRefs":[format!("cutex:artifact/{id}@1")]
        }),
    };
    let started = Instant::now();
    let mut plan = relay.plan(&context, &input).unwrap();
    files::resolve(&mut plan.operation, |reference| {
        crate::management::v2::file_data::resolve_browser_file(&context, reference)
    })
    .unwrap();
    assert_eq!(
        plan.operation["files"][0]["name"].as_str().unwrap().len(),
        255
    );
    relay
        .enqueue(Admission {
            key: request_id.clone(),
            request_id: request_id.clone(),
            digest: crate::approvals::request_digest(&input.arguments),
            authority: Authority {
                agent: context,
                actor: None,
                current: Arc::new(|| true),
                identity_current: Arc::new(|| true),
            },
            plan,
            title: "Select fixture".into(),
            deadline: started + files::TRANSFER_TIMEOUT,
            purpose: "agent",
            claim: None,
        })
        .unwrap();
    let marker = device_stream.receiver.recv().unwrap();
    let frame = relay.prepare_frame(&binding, &marker).unwrap().unwrap();
    let remaining = frame["remainingMs"].as_u64().unwrap();
    assert!((30_000..=225_000).contains(&remaining), "{frame}");

    let request_header = format!("X-Cutex-Browser-Request-Id: {request_id}\r\n");
    let lease_header = format!("X-Cutex-Browser-Lease-Id: {}\r\n", lease.lease_id);
    let both = format!("{request_header}{lease_header}");
    let get = |token: &str, path: &str, heads: &str| {
        let (status, _, body) = exchange_with(
            transfer_context(),
            "GET",
            path,
            Some(token),
            Vec::new(),
            "application/json",
            heads,
        );
        (status, serde_json::from_slice::<Value>(&body).unwrap())
    };
    let first = format!("{base}?offset=0&maxBytes=5");
    let last_activity = Instant::now() - Duration::from_secs(59);
    relay.state.lock().unwrap().leases.get_mut(&lease.lease_id).unwrap().touched = last_activity;
    let (status, ordinary) = get(&desktop.token, &first, "");
    assert_eq!(status, 200, "{ordinary}");
    assert_eq!(
        STANDARD
            .decode(ordinary["content"].as_str().unwrap())
            .unwrap(),
        [0; 5]
    );
    assert_eq!(get(&desktop.token, &first, &request_header).0, 400);
    assert_eq!(get(&desktop.token, &first, &lease_header).0, 400);
    assert_eq!(get(&other.token, &first, &both).0, 404);
    let wrong = format!("X-Cutex-Browser-Request-Id: wrong-request\r\n{lease_header}");
    assert_eq!(get(&desktop.token, &first, &wrong).0, 404);
    let latest = first.replace("/versions/1/", "/versions/latest/");
    assert_eq!(get(&desktop.token, &latest, &both).0, 400);
    assert_eq!(get(&desktop.token, &latest, "").0, 200);
    assert_eq!(relay.state.lock().unwrap().leases[&lease.lease_id].touched, last_activity);

    let reading = Instant::now();
    let mut received = Sha256::new();
    for offset in (0..size).step_by(BLOCK) {
        let count = (size - offset).min(BLOCK);
        let query = format!("{base}?offset={offset}&maxBytes={count}");
        let (status, window) = get(&desktop.token, &query, &both);
        assert_eq!(status, 200, "{window}");
        assert!(relay.state.lock().unwrap().leases[&lease.lease_id].touched >= reading);
        assert_eq!(window["version"], 1);
        assert_eq!(window["totalBytes"], size);
        assert_eq!(window["offset"], offset);
        let content = STANDARD
            .decode(window["content"].as_str().unwrap())
            .unwrap();
        assert_eq!(content.len(), count);
        received.update(&content);
        if paced {
            let target = Duration::from_secs_f64((offset + count) as f64 * 8.0 / 100_000_000.0);
            std::thread::sleep(target.saturating_sub(reading.elapsed()));
        }
    }
    assert_eq!(format!("{:x}", received.finalize()), sha);
    if paced {
        assert!(reading.elapsed() >= Duration::from_secs(85));
        eprintln!(
            "scoped artifact transferred {size} bytes in {:.2}s with a 100 Mbps cap",
            reading.elapsed().as_secs_f64()
        );
    }
    relay
        .state
        .lock()
        .unwrap()
        .requests
        .get_mut(&request_id)
        .unwrap()
        .deadline = Instant::now() - Duration::from_millis(1);
    let (status, expired) = get(&desktop.token, &first, &both);
    assert_eq!(status, 404, "{expired}");
    assert!(expired.get("content").is_none());
    assert_eq!(
        relay.receipt(&request_id).unwrap().status,
        Status::OutcomeUnknown
    );
    assert_eq!(device_stream.receiver.recv().unwrap()["kind"], "cancel");
}

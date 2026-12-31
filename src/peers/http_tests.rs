//! HTTP exchanges through the production Management dispatcher and peer routes.
//! The accepted socket is local; ConnectionInfo injects the remote listener
//! context, so authentication is exercised without depending on a tailnet.
use super::{pair, store::Store, tests::peer, token};
use crate::config::instance::{self, Selection};
use crate::management::{
    client_tokens::ClientTokenStore,
    listeners::{self, ConnectionInfo},
    server::{handle_management_request, ManagementRequestContext},
};
use serde_json::{json, Value};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    time::Duration,
};

const ROOT: &str = "peer-http-test-root-credential";
const ASK: &str = "ask-00000000000000000000000000000001";

struct PrivateInstance {
    root: PathBuf,
    previous: Selection,
}

impl PrivateInstance {
    fn new() -> Self {
        Self::with_enabled(true)
    }

    fn with_enabled(enabled: bool) -> Self {
        let root = crate::config::paths::home_dir()
            .unwrap()
            .join(format!("peer-http-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
        let previous = instance::selected().unwrap();
        instance::set_test_selection(Selection::Custom(root.join(".cutex")));
        Store::open()
            .unwrap()
            .settings(&json!({"enabled":enabled}))
            .unwrap();
        Self { root, previous }
    }
}

impl Drop for PrivateInstance {
    fn drop(&mut self) {
        listeners::set_current_connection(None);
        listeners::set_current_client_token(None);
        instance::set_test_selection(self.previous.clone());
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

pub(super) fn context() -> ManagementRequestContext {
    // Peer and authentication routes must never invoke native runtime callbacks.
    ManagementRequestContext {
        explicit_launch_action: |_, _| panic!("unexpected runtime action"),
        promote_quick_chat: |_, _, _| panic!("unexpected quick chat promotion"),
        adopt_saved_native: |_, _| panic!("unexpected native adoption"),
        review_agent_archive: |_, _| panic!("unexpected archive review"),
        owner_archive_action: |_, _| panic!("unexpected permanent archive"),
        settle_project_helper_archive: |_, _| panic!("unexpected helper settlement"),
        prepare_pa_project_director: |_, _| panic!("unexpected PA project Director preparation"),
        plan_pa_project_director: |_, _, _, _| panic!("unexpected PA project Director planner"),
        execute_pa_self_effect: |_| panic!("unexpected PA self effect"),
        settle_pa_self_action: |_,_,_,_,_| panic!("unexpected PA self settlement"),
        execute_agent_archive: |_, _| panic!("unexpected archive"),
        durable_agent_candidates: |_| panic!("unexpected agent candidates"),
        import_durable_agent: |_, _| panic!("unexpected agent import"),
        // The v2 dispatcher can materialize an event stream recovery reset
        // before routing a request. This fixture has no registered sessions.
        load_registry: || Ok(Default::default()),
        load_runtime_status: |_| panic!("unexpected runtime status"),
        forward_native_request: |_, _| panic!("unexpected native request"),
        respond_native_server_request: |_, _, _| panic!("unexpected native response"),
        handle_user_input: |_| panic!("unexpected user input"),
        flush_user_input_queue: |_, _, _| panic!("unexpected queue flush"),
        steer_user_input_queue: |_, _, _| panic!("unexpected queue steer"),
        interrupt_active_turn: |_, _, _, _| panic!("unexpected interrupt"),
        load_bootstrap_state: |_, _, _| panic!("unexpected bootstrap"),
        load_latest_plan: |_| panic!("unexpected plan"),
        // r290 P6
        load_board_plan: |_| serde_json::Value::Null,
        load_latest_token_usage: |_| panic!("unexpected usage"),
        revert_session_history: |_, _, _| panic!("unexpected revert"),
        delete_session: |_, _| panic!("unexpected session delete"),
        fork_session: |_, _, _| panic!("unexpected fork"),
        side_chat: |_, _, _| panic!("unexpected side chat"),
        open_offline_history: |_| panic!("unexpected history"),
        mutate_session: |_, _, _| panic!("unexpected session mutation"),
        online_session: |_, _, _| panic!("unexpected online request"),
        bind_project_authority: |_| panic!("unexpected project bind"),
        import_legacy_director_ownership: |_| panic!("unexpected ownership import"),
        reconcile_agent_reservation: |_| panic!("unexpected reservation"),
        abandon_agent_create: |_| panic!("unexpected reservation"),
        list_management_projects: |_| panic!("unexpected project list"),
        read_management_project: |_, _| panic!("unexpected project read"),
        update_management_project_presentation: |_, _| panic!("unexpected project update"),
        execute_management_operator_action: |_, _| panic!("unexpected operator action"),
        execute_personal_assistant_project_lifecycle: |_, _| panic!("unexpected PA lifecycle effect"),
        execute_management_project_mutation: |_, _| panic!("unexpected project mutation"),
        create_human_agent: |_, _| panic!("unexpected agent create"),
        create_human_session: |_, _| panic!("unexpected session create"),
    }
}

fn exchange(
    remote: bool,
    method: &str,
    path: &str,
    bearer: Option<&str>,
    instance_header: Option<&str>,
    body: &Value,
) -> (u16, Value) {
    let (status, _, raw) = exchange_raw(remote, method, path, bearer, instance_header, body);
    (status, serde_json::from_slice(&raw).unwrap())
}

fn exchange_raw(
    remote: bool,
    method: &str,
    path: &str,
    bearer: Option<&str>,
    instance_header: Option<&str>,
    body: &Value,
) -> (u16, String, Vec<u8>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let body = body.to_string();
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    if let Some(bearer) = bearer {
        request.push_str(&format!("Authorization: Bearer {bearer}\r\n"));
    }
    if let Some(id) = instance_header {
        request.push_str(&format!("X-Cutex-Peer-Instance: {id}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(&body);
    let client = std::thread::spawn(move || {
        let mut stream = TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut response = vec![];
        stream.read_to_end(&mut response).unwrap();
        response
    });
    let (mut server, _) = listener.accept().unwrap();
    listeners::set_current_connection(Some(ConnectionInfo {
        remote,
        peer: if remote {
            "100.64.0.12:43210".parse().unwrap()
        } else {
            "127.0.0.1:43210".parse().unwrap()
        },
    }));
    listeners::set_current_client_token(None);
    crate::http::server::set_keep_alive(crate::http::server::KeepAlive::Off);
    crate::http::server::set_extra_response_headers(String::new());
    crate::http::server::set_accept_gzip(false);
    let handled = handle_management_request(&mut server, None, Some(ROOT), context());
    listeners::set_current_connection(None);
    listeners::set_current_client_token(None);
    drop(server);
    handled.unwrap();
    let response = client.join().unwrap();
    let split = response.windows(4).position(|v| v == b"\r\n\r\n").unwrap();
    let headers = std::str::from_utf8(&response[..split]).unwrap();
    let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, headers.to_owned(), response[split + 4..].to_owned())
}

#[test]
fn session_avatar_picture_and_presentation_peer_http_require_current_export() {
    use base64::Engine;
    use sha2::{Digest, Sha256};
    const ID: &str = "cutex.00000000-0000-0000-0000-0000000000c7";
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let store = Store::open().unwrap();
    let (peer_id, bearer) = insert_peer(&store, "avatar-reader", false);
    let data = "UklGRh4AAABXRUJQVlA4TBEAAAAvH8AHAAdQoML0qf+BiOh/AAA=";
    let bytes = base64::engine::general_purpose::STANDARD.decode(data).unwrap();
    let version = format!("{:x}", Sha256::digest(&bytes));
    let mut record = crate::session::model::CutexSessionRecord::new(
        ID.into(), None, crate::platform::host::current_host_name(),
        instance.root.to_string_lossy().into_owned(), None,
    ).unwrap();
    record.agent_enabled = true;
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    record.avatar_picture_sha256 = Some(version.clone());
    record.profile = Some("profile-hidden-id".into());
    let profiles = serde_json::from_value(json!({
        "version": crate::profiles::model::STORE_VERSION, "active_account_id": null,
        "accounts": [{"id":"profile-hidden-id","name":"Studio West","email":"private@example.invalid",
            "plan_type":"internal-plan","cli_kind":"claude","provider_category":"zai",
            "options":{"provider":"glm","style":{"fg":"#aa22cc"}}}]
    })).unwrap();
    crate::profiles::store::save_store(&profiles).unwrap();
    let mut sessions = crate::session::model::CutexSessionStore::default();
    sessions.sessions.insert(ID.into(), record);
    let path = crate::config::paths::config_dir().unwrap()
        .join(crate::management::v2::session_avatars::DIR).join(&version);
    crate::config::atomic::write_private_bytes_atomic(&path, &bytes).unwrap();
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let path = format!("/peer/v1/agents/{ID}/avatar/{version}");
    let get = |path: &str| exchange(true, "GET", path, Some(&bearer), Some(&peer_id), &json!({}));
    assert_eq!(exchange(true, "GET", &path, None, Some(&peer_id), &json!({})).0, 401);
    store.with(|state| {
        state.peers.get_mut(&peer_id).unwrap().policy.inbound.exports.clear();
        Ok(())
    }).unwrap();
    assert_eq!(get(&path).0, 404);
    assert_eq!(get("/peer/v1/agents").1["agents"], json!([]));
    store.with(|state| {
        state.peers.get_mut(&peer_id).unwrap().policy.inbound.exports =
            vec![super::policy::Export::Agent { agent: ID.into() }];
        Ok(())
    }).unwrap();
    assert_eq!(get(&path), (200, json!({"version":version, "contentType":"image/webp", "data":data})));
    assert_eq!(get(&format!("/peer/v1/agents/{ID}/avatar/{}", "0".repeat(64))).0, 404);
    assert_eq!(get(&format!("/v2/sessions/{ID}/avatar")).0, 401);
    let (status, directory) = get("/peer/v1/agents");
    assert_eq!(status, 200);
    assert_eq!(directory["agents"][0]["avatar"], Value::Null);
    assert_eq!(directory["agents"][0]["avatarPicture"], json!({"kind":"picture","value":version,"version":version}));
    assert_eq!(directory["agents"][0]["presentation"], json!({
        "badgeColor":"#AA22CC", "providerCategory":"zai"
    }));
    assert!(!directory.to_string().contains("Studio West"));
    store.with(|state| {
        let paired = state.peers.get_mut(&peer_id).unwrap();
        paired.owner_pair_epoch = Some("fixture-pair".into());
        paired.owner_pair_confirmed = true;
        Ok(())
    }).unwrap();
    let (status, directory) = get("/peer/v1/agents");
    assert_eq!(status, 200);
    assert_eq!(directory["agents"][0]["presentation"], json!({
        "accountDisplayName":"Studio West", "badgeColor":"#AA22CC", "providerCategory":"zai"
    }));
    for private in ["profile-hidden-id", "private@example.invalid", "internal-plan"] {
        assert!(!directory.to_string().contains(private));
    }
    store.with(|state| {
        state.peers.get_mut(&peer_id).unwrap().policy.inbound.exports.clear();
        Ok(())
    }).unwrap();
    assert_eq!(get("/peer/v1/agents").1["agents"], json!([]));
    assert_eq!(get(&path).0, 404);
}

#[test]
fn peer_agent_avatar_proxy_requires_visibility_and_verifies_remote_bytes() {
    use base64::Engine;
    use sha2::{Digest, Sha256};
    use crate::management::client_tokens::DeviceScope;
    use crate::management::users::{Grant, OWNER, UserStore};

    const ID: &str = "cutex.00000000-0000-0000-0000-0000000000d7";
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let store = Store::open().unwrap();
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut pairing = peer();
    pairing.allow_loopback = true;
    pairing.urls = vec![format!("http://{}", upstream.local_addr().unwrap())];
    pairing.negotiated_features.push(crate::management::v2::session_avatars::PEER_FEATURE.into());
    let outbound = token::generate();
    store.insert(pairing.clone(), &outbound).unwrap();

    let data = "UklGRh4AAABXRUJQVlA4TBEAAAAvH8AHAAdQoML0qf+BiOh/AAA=";
    let bytes = base64::engine::general_purpose::STANDARD.decode(data).unwrap();
    let version = format!("{:x}", Sha256::digest(&bytes));
    let dto = json!({"version":version,"contentType":"image/webp","data":data});
    crate::management::v2::schema_export::assert_valid("peers", "agentAvatarPeerResponse", &dto);
    crate::management::v2::schema_export::assert_valid("peers", "agentAvatarProxyQuery", &json!({"version":version}));
    let directory_path = store.dir.join(format!("directory-{}.json", pairing.peer_id));
    let directory = |row: Value| {
        crate::config::atomic::write_private_pretty_json_atomic(
            &directory_path, &json!({"fetchedAt":null,"agents":[row]}), "peer directory",
        ).unwrap();
    };
    directory(json!({"cutexSessionId":ID,"avatarPicture":{"kind":"picture","value":version,"version":version}}));

    let users = UserStore::open_default().unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let owner = tokens.issue_scoped("avatar-owner-reader", DeviceScope::Read).unwrap();
    users.bind_token(&owner.token_id, Some(OWNER), "root").unwrap();
    let guest = users.create_user("Guest", None, Grant::default(), "root").unwrap();
    let scoped = tokens.issue_scoped("avatar-guest-reader", DeviceScope::Read).unwrap();
    users.bind_token(&scoped.token_id, Some(&guest.id), "root").unwrap();
    let path = format!("/v2/peers/{}/agents/{ID}/avatar", pairing.peer_id);
    let request = format!("{path}?version={version}");
    let get = |path: &str| exchange(true, "GET", path, Some(&owner.token), None, &Value::Null);
    assert_eq!(exchange(true, "GET", &request, None, None, &Value::Null).0, 401);
    assert_eq!(exchange(true, "GET", &request, Some(&scoped.token), None, &Value::Null).0, 403);
    let (status, invalid) = get(&path);
    assert_eq!((status, error_code(&invalid)), (400, Some("invalid_avatar_version")));
    let (status, missing) = get(&format!("{path}?version={}", "0".repeat(64)));
    assert_eq!((status, error_code(&missing)), (404, Some("avatar_not_found")));

    // Same validated dimensions and type, with different valid WebP bytes.
    // An extra metadata chunk is legal and changes only the content digest.
    let mut wrong_bytes = bytes.clone();
    wrong_bytes.extend_from_slice(b"EXIF\x02\0\0\0xx");
    let riff_size = (wrong_bytes.len() as u32 - 8).to_le_bytes();
    wrong_bytes[4..8].copy_from_slice(&riff_size);
    let mut bad_row = dto.clone();
    bad_row["data"] = json!(base64::engine::general_purpose::STANDARD.encode(wrong_bytes));
    let expected_path = format!("/peer/v1/agents/{ID}/avatar/{version}");
    let upstream = std::thread::spawn(move || {
        for (index, (status, body)) in [(200, dto.clone()), (200, bad_row), (404, json!({"code":"not_found"})), (200, dto)].into_iter().enumerate() {
            let (mut stream, _) = upstream.accept().unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let request = crate::http::server::read_simple_http_request(&mut stream).unwrap();
            assert_eq!(request.method, "GET");
            assert_eq!(request.path, expected_path);
            assert!(token::bearer(&request).is_some_and(|bearer| bearer == outbound));
            if index == 3 {
                crate::config::atomic::write_private_pretty_json_atomic(
                    &directory_path, &json!({"fetchedAt":null,"agents":[]}), "peer directory",
                ).unwrap();
            }
            crate::http::server::write_json_response(&mut stream, status, "fixture", &body).unwrap();
        }
    });
    let (status, head, actual) = exchange_raw(true, "GET", &request, Some(&owner.token), None, &Value::Null);
    assert_eq!((status, actual), (200, bytes));
    assert!(head.contains("Content-Type: image/webp"));
    assert!(head.contains(&format!("ETag: \"{version}\"")));
    assert!(head.contains("Cache-Control: private, no-cache"));
    let (status, refused) = get(&request);
    assert_eq!((status, error_code(&refused)), (502, Some("peer_avatar_unavailable")));
    let (status, gone) = get(&request);
    assert_eq!((status, error_code(&gone)), (404, Some("avatar_not_found")));
    let (status, stale) = get(&request);
    assert_eq!((status, error_code(&stale)), (404, Some("avatar_not_found")));
    upstream.join().unwrap();
}

#[test]
fn management_peer_directory_separates_same_session_id_and_withdraws_cached_presentation() {
    const ID: &str = "cutex.00000000-0000-0000-0000-0000000000db";
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let store = Store::open().unwrap();
    let make_peer = |id: &str, label: &str, remote_responses: Vec<(u16, Value)>| {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut pairing = peer();
        pairing.peer_id = id.into();
        pairing.label = label.into();
        pairing.allow_loopback = true;
        pairing.urls = vec![format!("http://{}", listener.local_addr().unwrap())];
        store.insert(pairing, &token::generate()).unwrap();
        std::thread::spawn(move || {
            for (index, (code, response)) in remote_responses.into_iter().enumerate() {
                let (mut stream, _) = listener.accept().unwrap();
                stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let request = crate::http::server::read_simple_http_request(&mut stream).unwrap();
                assert_eq!(request.path, if index % 2 == 0 { "/peer/v1/hello" } else { "/peer/v1/agents" });
                crate::http::server::write_json_response(&mut stream, code, "fixture", &response).unwrap();
            }
        })
    };
    let hello = |id| (200, json!({"instanceId":id,"protocol":1,"features":super::pair::FEATURES}));
    let first = "ci-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let second = "ci-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let a = make_peer(first, "fixture-a", vec![hello(first), (200, json!({"agents":[{"cutexSessionId":ID,"name":"Orbit",
        "presentation":{"badgeColor":"#123456","accountDisplayName":"Studio North","providerCategory":"kimi","token":"never-retained"}}]})),
        hello(first), (503, json!({"code":"fixture_unavailable"})), hello(first), (200, json!({"agents":[]}))]);
    let b = make_peer(second, "fixture-b", vec![hello(second), (200, json!({"agents":[{"cutexSessionId":ID,"name":"Orbit"}]}))]);
    let get = |id| exchange(false, "GET", &format!("/v2/peers/{id}/agents"), Some(ROOT), None, &Value::Null);
    let (status, fresh) = get(first);
    assert_eq!(status, 200);
    assert_eq!(fresh["stale"], false);
    assert_eq!(fresh["agents"][0]["presentation"], json!({"badgeColor":"#123456","accountDisplayName":"Studio North","providerCategory":"kimi"}));
    let (status, legacy) = get(second);
    assert_eq!(status, 200);
    assert_eq!(legacy["agents"][0]["cutexSessionId"], ID);
    assert!(legacy["agents"][0].get("presentation").is_none());
    let (status, cached) = get(first);
    assert_eq!(status, 200);
    assert_eq!(cached["stale"], true);
    assert_eq!(cached["agents"][0]["cutexSessionId"], ID);
    assert!(cached["agents"][0].get("presentation").is_none());
    let (status, revoked) = get(first);
    assert_eq!(status, 200);
    assert_eq!(revoked["stale"], false);
    assert_eq!(revoked["agents"], json!([]));
    a.join().unwrap();
    b.join().unwrap();
}

#[test]
fn http_settings_read_does_not_create_or_lock_the_peer_store() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::with_enabled(false);
    let store = Store::open().unwrap();
    assert!(!store.dir.exists());
    for _ in 0..2 {
        let (status, value) = exchange(false, "GET", "/v2/settings", Some(ROOT), None, &json!({}));
        assert_eq!(status, 200);
        assert_eq!(value["peers"]["enabled"], false);
        assert_eq!(value["peers"]["connectTimeoutSecs"], 5);
        assert_eq!(value["peers"]["readTimeoutSecs"], 30);
        assert!(!store.dir.exists());
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Root,
    Client,
    ActivePeer,
    PendingPeer,
    RefusedPeer,
    NoCredential,
}

struct Credential {
    name: &'static str,
    kind: Kind,
    bearer: Option<String>,
    instance_header: Option<String>,
}

fn error_code(value: &Value) -> Option<&str> {
    // Management's listener gate uses the standard v2 error envelope; peer
    // route semantic errors use the versioned peer protocol's flat envelope.
    value
        .get("code")
        .or_else(|| value.pointer("/error/code"))
        .and_then(Value::as_str)
}

fn insert_peer(store: &Store, label: &str, pending: bool) -> (String, String) {
    let mut peer = peer();
    peer.label = label.into();
    let inbound = token::generate();
    peer.inbound_token_sha256 = token::hash(&inbound);
    if pending {
        peer.pending_until = Some((chrono::Utc::now() + chrono::Duration::minutes(2)).to_rfc3339());
    }
    store.insert(peer.clone(), &token::generate()).unwrap();
    (peer.peer_id, inbound)
}

#[test]
fn sender_quota_upgrade_normalizes_legacy_limits_before_get_and_partial_patch() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let store = Store::open().unwrap();
    let (id, _) = insert_peer(&store, "active", false);
    let path = format!("/v2/peers/{id}");
    let seed = |asks, wakes| {
        store.with(|state| {
            let policy = &mut state.peers.get_mut(&id).unwrap().policy.inbound;
            policy.asks_per_hour = asks;
            policy.tell_wakes_per_hour = wakes;
            Ok(())
        }).unwrap();
    };
    seed(1_000_000, 60);
    let (status, data) = exchange(false, "GET", "/v2/peers", Some(ROOT), None, &json!({}));
    assert_eq!(status, 200, "{data}");
    let peer = data["peers"].as_array().unwrap().iter().find(|p| p["id"] == id).unwrap();
    assert_eq!(peer["policy"]["inbound"]["asksPerHour"], 100_000);
    let patch = |fields| exchange(false, "PATCH", &path, Some(ROOT), None,
        &json!({"policy":{"inbound":fields}}));
    let (status, data) = patch(json!({"tellWakesPerHour":19}));
    assert_eq!(status, 200, "{data}");
    let saved = Store::open().unwrap().get(&id).unwrap().policy.inbound;
    assert_eq!((saved.asks_per_hour, saved.tell_wakes_per_hour), (100_000, 19));
    seed(1_000_000, 1_000_000);
    let (status, data) = patch(json!({"tellWake":!saved.tell_wake}));
    assert_eq!(status, 200, "{data}");
    let next = store.get(&id).unwrap().policy.inbound;
    assert_eq!((next.asks_per_hour, next.tell_wakes_per_hour), (100_000, 100_000));
    assert_ne!(next.tell_wake, saved.tell_wake);
    assert_eq!(patch(json!({"asksPerHour":1_000_000})).0, 400);
}

#[test]
fn sender_quota_management_patches_both_limits_in_one_revision_or_neither() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let store = Store::open().unwrap();
    let (id, _) = insert_peer(&store, "active", false);
    let path = format!("/v2/peers/{id}");
    let patch = |tells: u64, wakes: u64| exchange(false, "PATCH", &path, Some(ROOT), None,
        &json!({"policy":{"inbound":{"asksPerHour":tells,"tellWakesPerHour":wakes}}}));
    let revision = store.get(&id).unwrap().policy_revision;
    let (status, data) = patch(100_000, 19);
    assert_eq!(status, 200, "{data}");
    let check_pair = || {
        let saved = Store::open().unwrap().get(&id).unwrap();
        assert_eq!(saved.policy_revision, revision + 1);
        assert_eq!(saved.policy.inbound.asks_per_hour, 100_000);
        assert_eq!(saved.policy.inbound.tell_wakes_per_hour, 19);
        let (status, usage) = exchange(false, "GET",
            &format!("{path}/tell-rate-limit?senderSessionId=member"), Some(ROOT), None, &json!({}));
        assert_eq!(status, 200);
        assert_eq!(usage["rateLimit"]["limit"], 100_000);
        assert_eq!(usage["wakeRateLimit"]["limit"], 19);
    };
    check_pair();
    for (tells, wakes) in [(1_000_000, 5), (5, 1_000_000), (0, 5), (5, 0)] {
        let (status, body) = patch(tells, wakes);
        assert_eq!(status, 400, "{body}");
        check_pair();
    }
}

#[test]
fn delegation_quota_receiver_keeps_replays_and_metering_separate_from_authorization() {
    use super::{asks::quota, policy::Export};
    use crate::management::instance::PEER_FIXTURE_ID;
    const TARGET: &str = "cutex.00000000-0000-0000-0000-0000000000c7";
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let mut record = crate::session::model::CutexSessionRecord::new(
        TARGET.into(), None, crate::platform::host::current_host_name(),
        instance.root.to_string_lossy().into_owned(), None,
    ).unwrap();
    record.agent_enabled = true;
    record.formal_agent_name = Some("recipient".into());
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    let mut sessions = crate::session::model::CutexSessionStore::default();
    sessions.sessions.insert(TARGET.into(), record);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let destination = Store::open().unwrap();
    let source = Store::at(instance.root.join("source"));
    source.with(|s| {s.settings.enabled = true; Ok(())}).unwrap();
    let mut a = peer();
    let mut b = peer();
    let forward = token::generate();
    let reverse = token::generate();
    for p in [&mut a, &mut b] {
        p.owner_pair_confirmed = true;
        p.owner_pair_epoch = Some("pair".into());
        p.negotiated_features.push(super::pa_scope::FEATURE.into());
    }
    a.inbound_token_sha256 = token::hash(&forward);
    a.policy.inbound.exports = vec![Export::Agent {agent: TARGET.into()}];
    a.policy.inbound.asks_per_hour = 1;
    a.policy.inbound.max_open_asks = 3;
    b.inbound_token_sha256 = token::hash(&reverse);
    source.insert(b.clone(), &forward).unwrap();
    destination.insert(a.clone(), &reverse).unwrap();
    struct Restore(Option<String>);
    impl Drop for Restore {
        fn drop(&mut self) {PEER_FIXTURE_ID.with(|id| id.replace(self.0.take()));}
    }
    let _restore = Restore(PEER_FIXTURE_ID.with(|id| id.replace(Some(b.peer_id.clone()))));
    let sender = format!("cutex.{}",uuid::Uuid::new_v4());
    let mut request = super::tests::remote_record().1.remote.unwrap().request;
    request.target = TARGET.into();
    request.requester.cutex_session_id = sender.clone();
    request.requester.name = Some("Director".into());
    request.options = crate::asks::model::AskOptions::default();
    request.request_sha256 = request.digest();
    let id = |n: u8| format!("ask-{n:032x}");
    let put = |n, body: &Value| exchange(false, "PUT", &format!("/peer/v1/asks/{}",id(n)), Some(&forward), Some(&a.peer_id), body);
    let attest = |n, caller: &str| {
        PEER_FIXTURE_ID.with(|value| value.replace(Some(a.peer_id.clone())));
        let wire = quota::outbound(&source, &b, &id(n), Some(caller), &request, json!(request));
        PEER_FIXTURE_ID.with(|value| value.replace(Some(b.peer_id.clone())));
        wire
    };
    let legacy = attest(1, &sender);
    assert!(legacy.get("quotaProof").is_none());
    let (status, reply) = put(1,&legacy);
    assert_eq!(status,200,"{reply}");
    assert_eq!(put(1,&legacy), (200,reply));
    let mut fake = legacy.clone();
    fake["ownerSource"] = json!({"inputId":"fake","turnId":"fake"});
    fake["requester"]["role"] = json!("director");
    fake["hourlyExempt"] = json!(true);
    fake["quotaProof"] = json!({"tag":"false","issued":chrono::Utc::now().timestamp()});
    let (status, refusal) = put(2,&fake);
    assert_eq!(status,429,"{refusal}");
    assert_eq!(refusal["code"],"peer_rate_limited");
    let rate = &refusal["details"]["rateLimit"];
    assert_eq!(rate["kind"],"asksPerHour");
    assert_eq!(rate["count"],1);
    assert_eq!(rate["senderSessionId"],sender);
    assert_eq!(rate["retryAfterSecs"],refusal["details"]["retryAfterSecs"]);
    assert!(rate["resetAt"].is_string());
    let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
    {
        let _guard = roster.lock_mutations().unwrap();
        roster.with_state(true, |mut state| {
            let project = crate::agent_management::ProjectId::new("quota").unwrap();
            state.projects.insert(project,serde_json::from_value(json!({
                "project_id":"quota","authorized_director_session":sender,"authority_epoch":1,
                "updated_at":"2026-12-22T00:00:00Z"
            })).unwrap());
            Ok((state, (), true))
        }).unwrap();
    }
    assert!(attest(2, "another").get("quotaProof").is_none());
    let signed = attest(2, &sender);
    assert!(signed["quotaProof"].is_object());
    assert_eq!(put(3,&signed).0,429,"proof replayed under a different id");
    let (status, data) = put(2,&signed);
    assert_eq!(status,200,"{data}");
    assert_eq!(put(2,&legacy).0,200,"same create digest on retry");
    assert_eq!(put(3,&legacy).0,429,"old endpoints never inherit the caller's role");
    let mut other = request.clone();
    other.requester.cutex_session_id = format!("cutex.{}",uuid::Uuid::new_v4());
    other.request_sha256 = other.digest();
    let (status, data) = put(3,&json!(other));
    assert_eq!(status,200,"{data}");
    let (status, full) = put(4,&attest(4,&sender));
    assert_eq!(status,429,"{full}");
    assert_eq!(full["details"],json!({"rateLimit":{"kind":"maxOpenAsks","scope":"peer",
        "peerId":a.peer_id,"limit":3,"count":3,"settingsPath":format!("/v2/peers/{}",a.peer_id),
        "settingsField":"policy.inbound.maxOpenAsks"}}));
    let state = crate::asks::store::AskStore::open_default().unwrap().snapshot().unwrap();
    assert!(state.asks[&id(2)].peer_inbound.as_ref().unwrap().hourly_exempt);
    assert!(!state.asks[&id(1)].peer_inbound.as_ref().unwrap().hourly_exempt);
    destination.with(|s| {s.peers.get_mut(&a.peer_id).unwrap().policy.inbound.asks = false; Ok(())}).unwrap();
    assert_eq!(put(5,&attest(5,&sender)).0,403,"proof does not grant access");
}

#[test]
fn sender_quota_management_read_is_authenticated_read_only_and_uses_current_policy() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let store = Store::open().unwrap();
    let (id, inbound) = insert_peer(&store, "active", false);
    let sender = "cutex.00000000-0000-0000-0000-0000000000ca";
    let base = format!("/v2/peers/{id}");
    let path = format!("{base}/tell-rate-limit?senderSessionId={sender}");
    assert_ne!(exchange(false, "GET", &path, Some(&inbound), Some(&id), &json!({})).0, 200);
    let list = || exchange(false,"GET",&format!("{base}/tell-rate-limit"),Some(ROOT),None,&json!({}));
    assert_eq!(list(),(200,json!({"rateLimits":[],"truncated":false})));
    assert_eq!(exchange(false,"GET",&format!("{base}/tell-rate-limit?senderSessionId="),Some(ROOT),None,&json!({})).0,400);
    let read = || exchange(false,"GET",&path,Some(ROOT),None,&json!({}));
    let (status, body) = read();
    assert_eq!(status,200,"{body}");
    assert_eq!(body["rateLimit"]["count"],0);
    assert_eq!(body["rateLimit"]["limit"],60);
    assert_eq!(body["rateLimit"]["retryAfterSecs"],0);
    assert_eq!(body["rateLimit"]["resetAt"],Value::Null);
    assert_eq!(body["wakeRateLimit"]["kind"],"tellWakesPerHour");
    assert_eq!(body["wakeRateLimit"]["count"],0);
    let file = store.dir.join("tell-receipts.json");
    assert!(!file.exists());
    let (status, reply) = exchange(false,"PATCH",&base,Some(ROOT),None,
        &json!({"policy":{"inbound":{"asksPerHour":1}}}));
    assert_eq!(status,200,"{reply}");
    let data = json!({"peers":{},"hourly":{(id.clone()):{(sender):[chrono::Utc::now().timestamp_millis()]}}});
    let bytes = serde_json::to_vec(&data).unwrap();
    std::fs::write(&file, &bytes).unwrap();
    let (status, body) = read();
    assert_eq!(status,200);
    assert_eq!(body["rateLimit"]["limit"],1);
    assert_eq!(body["rateLimit"]["count"],1);
    assert_eq!(body["rateLimit"]["settingsPath"],base);
    assert!(body["rateLimit"]["retryAfterSecs"].as_u64().unwrap() > 300);
    assert_eq!(std::fs::read(file).unwrap(),bytes);
    let now = chrono::Utc::now().timestamp_millis();
    let mut counts = serde_json::Map::new();
    for i in 0..201 { counts.insert(format!("s{i:03}"),json!([now])); }
    counts.insert(sender.into(),json!([now,now]));
    counts.insert("expired".into(),json!([now - 3_600_001,now - 3_600_001,now - 3_600_001]));
    let snapshot = json!({"hourly":{(id.clone()):counts},"wakeHourly":{(id.clone()):{(sender):[now]}},
        "senderNames":{(id.clone()):{(sender):"alice"}}});
    std::fs::write(store.dir.join("tell-receipts.json"),snapshot.to_string()).unwrap();
    let (status, data) = list();
    assert_eq!(status,200);
    assert_eq!(data["truncated"],true);
    let rows = data["rateLimits"].as_array().unwrap();
    assert_eq!(rows.len(),200);
    assert_eq!(rows[0]["senderName"],"alice");
    assert_eq!(rows[0]["senderSessionId"],sender);
    assert_eq!(rows[0]["rateLimit"]["count"],2);
    assert_eq!(rows[0]["wakeRateLimit"]["count"],1);
    assert_eq!(rows[1]["senderSessionId"],"s000");
    assert_eq!(rows[1]["senderName"],Value::Null);
    assert_eq!(rows[199]["senderSessionId"],"s198");
    let cursor = data["nextCursor"].as_str().unwrap();
    let page = |query: &str| exchange(false, "GET", &format!("{base}/tell-rate-limit?{query}"), Some(ROOT), None, &json!({}));
    let (status, tail) = page(&format!("cursor={cursor}"));
    assert_eq!(status, 200);
    assert_eq!(tail["truncated"], false);
    assert!(tail.get("nextCursor").is_none());
    let rows = tail["rateLimits"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["senderSessionId"], "s199");
    assert_eq!(rows[1]["senderSessionId"], "s200");
    for q in ["cursor=", "cursor=!!", &format!("cursor={cursor}&senderSessionId={sender}")] {
        assert_eq!(page(q).0, 400);
    }
}

#[test]
fn local_owner_can_set_and_clear_the_relay_without_repairing() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let store = Store::open().unwrap();
    let (id, inbound) = insert_peer(&store, "active", false);
    let management_token = ClientTokenStore::open_default()
        .unwrap()
        .issue("peer-relay-http")
        .unwrap();
    let original = store.get(&id).unwrap();
    let path = format!("/v2/peers/{id}");
    let set = json!({"relayUrl":"http://127.0.0.1:32470"});
    let (paired, _) = ClientTokenStore::open_default()
        .unwrap()
        .issue_device("owner-phone", "Phone", "android")
        .unwrap();
    crate::management::users::UserStore::open_default()
        .unwrap()
        .bind_token(&paired.token_id, Some("owner"), "pairing-code")
        .unwrap();
    let (status, reply) = exchange(false, "PATCH", &path, Some(&paired.token), None, &set);
    assert_eq!((status, error_code(&reply)), (403, Some("owner_local_only")));
    let (status, reply) = exchange(true, "PATCH", &path, Some(&management_token.token), None, &set);
    assert_eq!((status, error_code(&reply)), (403, Some("loopback_only")));
    let (status, reply) = exchange(false, "PATCH", &path, Some(ROOT), None,
        &json!({"relayUrl":"http://localhost:32470"}));
    assert_eq!((status, error_code(&reply)), (400, Some("peer_url_insecure")));
    let (status, reply) = exchange(false, "PATCH", &path, Some(ROOT), None, &set);
    assert_eq!(status, 200, "{reply}");
    assert_eq!(reply["peer"]["relayUrl"], set["relayUrl"]);
    let peer = store.authenticate(&inbound, &id).unwrap();
    assert_eq!(peer.urls, original.urls);
    assert_eq!(peer.created_at, original.created_at);
    assert_eq!(peer.allow_loopback, original.allow_loopback);
    assert_eq!(peer.policy_revision, original.policy_revision);
    assert_eq!(peer.grant_revision(), original.grant_revision());
    let (status, reply) = exchange(false, "PATCH", &path, Some(ROOT), None, &json!({"relayUrl":null}));
    assert_eq!(status, 200, "{reply}");
    assert!(reply["peer"].get("relayUrl").is_none());
    assert_eq!(store.get(&id).unwrap().relay_url, None);
}

#[test]
fn management_and_peer_routes_enforce_the_http_credential_matrix() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let store = Store::open().unwrap();
    let (active_id, active_token) = insert_peer(&store, "active", false);
    let (pending_id, pending_token) = insert_peer(&store, "pending", true);
    let (revoked_id, revoked_token) = insert_peer(&store, "revoked", false);
    store.remove(&revoked_id).unwrap();
    let management_token = ClientTokenStore::open_default()
        .unwrap()
        .issue("peer-http-matrix")
        .unwrap()
        .token;
    let credentials = [
        Credential {
            name: "root",
            kind: Kind::Root,
            bearer: Some(ROOT.into()),
            instance_header: None,
        },
        Credential {
            name: "valid-cxm1",
            kind: Kind::Client,
            bearer: Some(management_token),
            instance_header: None,
        },
        Credential {
            name: "valid-cxp1",
            kind: Kind::ActivePeer,
            bearer: Some(active_token.clone()),
            instance_header: Some(active_id.clone()),
        },
        Credential {
            name: "wrong-instance",
            kind: Kind::RefusedPeer,
            bearer: Some(active_token),
            instance_header: Some(pending_id.clone()),
        },
        Credential {
            name: "revoked-cxp1",
            kind: Kind::RefusedPeer,
            bearer: Some(revoked_token),
            instance_header: Some(revoked_id),
        },
        Credential {
            name: "pending-cxp1",
            kind: Kind::PendingPeer,
            bearer: Some(pending_token),
            instance_header: Some(pending_id),
        },
        Credential {
            name: "wrong-cxp1",
            kind: Kind::RefusedPeer,
            bearer: Some(token::generate()),
            instance_header: Some(active_id.clone()),
        },
        Credential {
            name: "absent",
            kind: Kind::NoCredential,
            bearer: None,
            instance_header: None,
        },
    ];
    let owner_write = format!("/v2/peers/{active_id}");
    let ask_read = format!("/peer/v1/asks/{ASK}");
    let ask_op = format!("{ask_read}/ops");
    let routes = [
        ("GET", "/v2/peers", json!({}), 200, ""),
        ("PATCH", owner_write.as_str(), json!({}), 200, ""),
        ("GET", "/peer/v1/hello", json!({}), 200, ""),
        ("GET", "/peer/v1/agents", json!({}), 200, ""),
        ("POST", super::names::ROUTE, json!({"target":"old","unknown":true}), 400, "invalid_request"),
        ("POST", crate::personal_assistants::default_target::ROUTE, json!({}), 400, "invalid_request"),
        ("POST", crate::personal_assistants::default_target::ROUTE,
            json!({"instanceId":crate::management::instance::instance_id(),"assistantId":"pa-missing"}),
            403,"peer_policy_denied"),
        ("GET", ask_read.as_str(), json!({}), 404, "ask_not_found"),
        (
            "PUT",
            ask_read.as_str(),
            json!({}),
            400,
            "peer_protocol_error",
        ),
        (
            "POST",
            ask_op.as_str(),
            json!({"opId":"pop-http-matrix","op":"stop"}),
            404,
            "ask_not_found",
        ),
        (
            "POST",
            "/peer/v1/events",
            json!({"fromInstanceId":active_id,"events":[]}),
            200,
            "",
        ),
    ];
    let mut count = 0;
    for remote in [false, true] {
        for credential in &credentials {
            for (method, path, body, route_status, route_code) in &routes {
                let is_peer = path.starts_with("/peer/");
                let (expected_status, expected_code) = if is_peer {
                    match credential.kind {
                        Kind::ActivePeer => (*route_status, *route_code),
                        Kind::PendingPeer if *path == "/peer/v1/hello" => (200, ""),
                        Kind::PendingPeer => (409, "pair_incomplete"),
                        _ => (401, "peer_credential_required"),
                    }
                } else {
                    match credential.kind {
                        Kind::Root if remote => (401, "remote_credential_refused"),
                        Kind::Root => (200, ""),
                        Kind::Client if remote && *method != "GET" => (403, "loopback_only"),
                        Kind::Client => (200, ""),
                        Kind::NoCredential => (401, "unauthorized"),
                        _ => (401, "remote_credential_refused"),
                    }
                };
                let (status, value) = exchange(
                    remote,
                    method,
                    path,
                    credential.bearer.as_deref(),
                    credential.instance_header.as_deref(),
                    body,
                );
                assert_eq!(
                    status, expected_status,
                    "credential={} remote={remote} {method} {path}",
                    credential.name
                );
                if !expected_code.is_empty() {
                    assert_eq!(
                        error_code(&value),
                        Some(expected_code),
                        "credential={} remote={remote} {method} {path}",
                        credential.name
                    );
                }
                count += 1;
            }
        }
    }
    assert_eq!(count, 2*credentials.len()*routes.len());
    assert!(store.get(&active_id).unwrap().enabled);
}

#[test]
fn http_pair_callback_abort_and_unpair_follow_the_connection_and_lifecycle() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let store = Store::open().unwrap();
    for remote in [true, false] {
        let invitation = pair::invite(&json!({})).unwrap();
        let newcomer = peer();
        let (status, value) = exchange(
            remote,
            "POST",
            "/peer/v1/pair",
            None,
            None,
            &json!({
                "code":invitation["code"], "instanceId":newcomer.peer_id,
                "hostId":"callback-test", "label":"callback-test",
                "url":"http://127.0.0.1:26270", "tokenForYou":token::generate()
            }),
        );
        if remote {
            assert_eq!(status, 403);
            assert_eq!(value["code"], "peer_callback_forbidden");
            assert!(store.get(&newcomer.peer_id).is_err());
        } else {
            assert_eq!(status, 200);
            let pending = store.get(&newcomer.peer_id).unwrap();
            assert!(pending.allow_loopback);
            assert!(pending.pending_until.is_some());
            let (status, _) = exchange(
                false,
                "POST",
                "/peer/v1/abort",
                value["tokenForYou"].as_str(),
                Some(&newcomer.peer_id),
                &json!({}),
            );
            assert_eq!(status, 200);
            assert!(store.get(&newcomer.peer_id).is_err());
        }
    }
    let (active_id, active_token) = insert_peer(&store, "active", false);
    for remote in [false, true] {
        let before = store.get(&active_id).unwrap();
        let (status, value) = exchange(
            remote,
            "POST",
            "/peer/v1/confirm",
            Some(&active_token),
            Some(&active_id),
            &json!({}),
        );
        assert_eq!(status, 200);
        assert_eq!(value["confirmed"], true);
        assert_eq!(store.get(&active_id).unwrap(), before);
        let (status, value) = exchange(
            remote,
            "POST",
            "/peer/v1/abort",
            Some(&active_token),
            Some(&active_id),
            &json!({}),
        );
        assert_eq!(status, 409);
        assert_eq!(value["code"], "peer_already_active");
        assert!(store.get(&active_id).unwrap().enabled);
    }
    let (status, _) = exchange(
        true,
        "POST",
        "/peer/v1/unpair",
        Some(&active_token),
        Some(&active_id),
        &json!({}),
    );
    assert_eq!(status, 200);
    let removed = store.get(&active_id).unwrap();
    assert_eq!(removed.status, "removedByPeer");
    assert!(!removed.enabled);
    assert!(store.secret(&active_id).is_err());
    let (status, value) = exchange(
        true,
        "GET",
        "/peer/v1/hello",
        Some(&active_token),
        Some(&active_id),
        &json!({}),
    );
    assert_eq!(status, 401);
    assert_eq!(value["code"], "peer_credential_required");
}

/// Person identity (P2 §4): a peer whose remote owner key belongs to a local
/// user is bound to that user when the invite left the user to the default;
/// an explicit invite user always wins; the response carries our owner keys.
#[test]
fn http_pair_binds_a_known_remote_owner_person_unless_the_invite_names_a_user() {
    use base64::Engine;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let store = Store::open().unwrap();
    let users = crate::management::users::UserStore::open_default().unwrap();
    let key = |seed: u8| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([seed; 32]);
    let colleague = users
        .create_user("Colleague", None, crate::management::users::Grant::default(), "root")
        .unwrap();
    users.set_person_keys(&colleague.id, vec![(key(21), None)], "root").unwrap();
    users.set_person_keys("owner", vec![(key(22), None)], "root").unwrap();
    for (n, (invite, expected)) in [(json!({}), colleague.id.clone()), (json!({"userId": "owner"}), "owner".to_string())].into_iter().enumerate() {
        let invitation = pair::invite(&invite).unwrap();
        let newcomer = peer();
        let (status, value) = exchange(
            false,
            "POST",
            "/peer/v1/pair",
            None,
            None,
            &json!({
                "code":invitation["code"], "instanceId":newcomer.peer_id,
                "hostId":"person-test", "label":format!("person-test-{n}"),
                "url":"http://127.0.0.1:26270", "tokenForYou":token::generate(),
                "ownerPersonKeys":[key(21), "junk"]
            }),
        );
        assert_eq!(status, 200, "{value}");
        assert_eq!(value["ownerPersonKeys"], json!([key(22)]));
        assert_eq!(store.get(&newcomer.peer_id).unwrap().user_id, expected, "{invite}");
        let persons = users.persons_snapshot().unwrap();
        assert_eq!(persons.peer_persons[&newcomer.peer_id], vec![key(21)]);
    }
    let audit = std::fs::read_to_string(users.dir().join("audit.jsonl")).unwrap();
    assert_eq!(audit.matches("peerAutoBound").count(), 1);
}

/// Two instances exchange real HTTP: the sender's delivery worker reaches the
/// receiver's dispatcher, and the desktop view comes from the sender's own
/// Management route. Instance selection and identity are thread-local, so each
/// side keeps its own stores.
fn delegation_limit_reaches_the_desktop(kind: &str) {
    use super::{model::Op, policy::Export, worker};
    use crate::asks::{model::Hold, store::AskStore};
    use crate::management::instance::PEER_FIXTURE_ID;
    const TARGET: &str = "cutex.00000000-0000-0000-0000-0000000000c7";
    struct Identity(Option<String>);
    impl Identity {
        fn set(id: &str) -> Self {
            Self(PEER_FIXTURE_ID.with(|value| value.replace(Some(id.into()))))
        }
    }
    impl Drop for Identity {
        fn drop(&mut self) {
            PEER_FIXTURE_ID.with(|value| value.replace(self.0.take()));
        }
    }

    let (_, mut template, _) = super::tests::remote_record();
    let routing = worker::TransportRoutingFixture::new(&mut template);
    let (mut sender, mut receiver) = (peer(), peer());
    let (forward, reverse) = (token::generate(), token::generate());
    sender.inbound_token_sha256 = token::hash(&forward);
    sender.policy.inbound.exports = vec![Export::Agent { agent: TARGET.into() }];
    sender.policy.inbound.asks_per_hour = if kind == "asksPerHour" { 1 } else { 60 };
    sender.policy.inbound.max_open_asks = if kind == "maxOpenAsks" { 1 } else { 20 };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    receiver.inbound_token_sha256 = token::hash(&reverse);
    receiver.urls = vec![format!("http://{}", listener.local_addr().unwrap())];
    receiver.allow_loopback = true;
    receiver.last_seen_at = Some((chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339());

    let (known, own_id) = (sender.clone(), receiver.peer_id.clone());
    let server = std::thread::spawn(move || {
        let instance = PrivateInstance::new();
        let _identity = Identity::set(&own_id);
        let mut record = crate::session::model::CutexSessionRecord::new(
            TARGET.into(), None, crate::platform::host::current_host_name(),
            instance.root.to_string_lossy().into_owned(), None,
        ).unwrap();
        record.agent_enabled = true;
        record.formal_agent_name = Some("recipient".into());
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        let mut sessions = crate::session::model::CutexSessionStore::default();
        sessions.sessions.insert(TARGET.into(), record);
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
        let store = Store::open().unwrap();
        store.insert(known.clone(), &reverse).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        // The second delegation is refused once, then the owner raises the limit.
        for index in 0..3 {
            if index == 2 {
                store.with(|state| {
                    let inbound = &mut state.peers.get_mut(&known.peer_id).unwrap().policy.inbound;
                    inbound.asks_per_hour = 60;
                    inbound.max_open_asks = 20;
                    Ok(())
                }).unwrap();
            }
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(std::time::Instant::now() < deadline, "missing request {index}");
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("accept: {error}"),
                }
            };
            stream.set_nonblocking(false).unwrap();
            listeners::set_current_connection(Some(ConnectionInfo {
                remote: false,
                peer: "127.0.0.1:43210".parse().unwrap(),
            }));
            listeners::set_current_client_token(None);
            crate::http::server::set_keep_alive(crate::http::server::KeepAlive::Off);
            crate::http::server::set_extra_response_headers(String::new());
            crate::http::server::set_accept_gzip(false);
            handle_management_request(&mut stream, None, Some(ROOT), context()).unwrap();
        }
        AskStore::open_default().unwrap().snapshot().unwrap().asks.len()
    });

    let _identity = Identity::set(&sender.peer_id);
    let peers = Store::open().unwrap();
    peers.settings(&json!({"enabled":true})).unwrap();
    peers.insert(receiver.clone(), &forward).unwrap();
    let id = |n: u8| format!("ask-{n:032x}");
    let caller = template.requester.session().unwrap().to_owned();
    let asks = AskStore::open_default().unwrap();
    asks.with_state(|state| {
        routing.seed_policy(state);
        for n in [1, 2] {
            let mut ask = template.clone();
            ask.ask_id = id(n);
            ask.action_id = format!("limit-chain-{n}");
            ask.hold = Some(Hold::PeerUnreachable);
            let remote = ask.remote.as_mut().unwrap();
            remote.peer_id = receiver.peer_id.clone();
            remote.label = receiver.label.clone();
            remote.request.target = TARGET.into();
            remote.request.options = Default::default();
            remote.request.request_sha256 = remote.request.digest();
            remote.sync.pending_ops = vec![Op {
                op_id: format!("pop-{n}"), op: "create".into(), outcome: None, reason: None,
            }];
            state.asks.insert(ask.ask_id.clone(), ask.into());
        }
    }).unwrap();
    let schema = crate::management::v2::schema_export::validator("asks", "remote").unwrap();
    let desktop = |n: u8| {
        let (status, detail) = exchange(false, "GET", &format!("/v2/asks/{}", id(n)), Some(ROOT), None, &json!({}));
        assert_eq!(status, 200, "{detail}");
        let (status, list) = exchange(false, "GET", "/v2/asks", Some(ROOT), None, &json!({}));
        assert_eq!(status, 200, "{list}");
        let shown = &detail["ask"];
        assert!(schema.is_valid(&shown["remote"]), "{}", shown["remote"]);
        let row = list["asks"].as_array().unwrap().iter().find(|row| row["askId"] == id(n)).unwrap();
        assert_eq!(row["remote"], shown["remote"], "the list and the detail agree");
        assert_eq!(row["crossHost"], shown["crossHost"]);
        shown.clone()
    };

    worker::send_peer(&peers, &asks, &receiver.peer_id).unwrap();
    let first = desktop(1);
    assert_eq!(first["crossHost"]["receipt"]["state"], "deliveredToPeer", "{first}");
    let waiting = desktop(2);
    let limit = &waiting["remote"]["rateLimit"];
    assert_eq!(waiting["remote"]["lastError"], "peer_rate_limited", "{waiting}");
    assert_eq!(limit["kind"], kind, "{waiting}");
    assert_eq!((&limit["limit"], &limit["count"]), (&json!(1), &json!(1)));
    assert_eq!(limit["peerId"], sender.peer_id, "the receiver's ID for this host");
    assert_eq!(limit["settingsPath"], format!("/v2/peers/{}", sender.peer_id));
    assert_eq!(limit["settingsField"], format!("policy.inbound.{kind}"));
    if kind == "asksPerHour" {
        assert_eq!((&limit["scope"], &limit["senderSessionId"]), (&json!("peerSender"), &json!(caller)));
        assert!((1..=3600).contains(&limit["retryAfterSecs"].as_u64().unwrap()));
        assert!(limit["resetAt"].is_string());
    } else {
        assert_eq!(limit["scope"], "peer");
        assert!(limit.get("senderSessionId").is_none());
        assert!(limit["retryAfterSecs"].is_null() && limit["resetAt"].is_null());
    }
    assert_eq!(waiting["crossHost"]["peer"]["instanceId"], receiver.peer_id);
    assert_eq!(waiting["crossHost"]["receipt"],
        json!({"state":"queuedAtSource","reason":null,"confirmedAt":null}));

    // The refusal leaves the original operation queued for the normal retry.
    asks.with_state(|state| {
        let sync = &mut state.asks.get_mut(&id(2)).unwrap().remote.as_mut().unwrap().sync;
        assert_eq!((sync.failures, sync.pending_ops[0].op_id.as_str()), (1, "pop-2"));
        assert!(sync.next_attempt_at.take().is_some());
    }).unwrap();
    worker::send_peer(&peers, &asks, &receiver.peer_id).unwrap();
    assert_eq!(server.join().unwrap(), 2, "one copy of each delegation");
    let delivered = desktop(2);
    assert!(delivered["remote"].get("rateLimit").is_none(), "{delivered}");
    assert!(delivered["remote"]["lastError"].is_null(), "{delivered}");
    assert_eq!(delivered["crossHost"]["receipt"]["state"], "deliveredToPeer");
}

#[test]
fn hourly_delegation_limit_reaches_the_desktop_and_clears_on_delivery() {
    delegation_limit_reaches_the_desktop("asksPerHour");
}

#[test]
fn open_delegation_limit_reaches_the_desktop_and_clears_on_delivery() {
    delegation_limit_reaches_the_desktop("maxOpenAsks");
}

mod stall;

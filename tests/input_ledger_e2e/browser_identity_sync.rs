//! Browser-directory sync through the real owner Management and paired peer lanes.
use crate::daemon::{http_request, http_request_with_headers, Daemon, DaemonOptions, PrivateHome};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    time::{Duration, Instant},
};

const DIR: &str = "/v2/browser-identities";
const REGISTER: &str = "/v2/browser-identities/desktop";
const SETTINGS: &str = "/v2/browser-identities/sync";
const MUTATE: &str = "/v2/browser-identities/mutations";
const ID: &str = "52a342eca8144828a53ed2efa555116b";

fn start(name: &str, executable: Option<PathBuf>) -> Daemon {
    // Peers have an existing config but no preloaded sessions.
    let home = PrivateHome::create(name);
    home.seed_existing_instance();
    let mut daemon = Daemon::configure(
        home,
        DaemonOptions {
            executable,
            peers: true,
            ..DaemonOptions::default()
        },
    );
    daemon.start();
    request(
        &daemon,
        "PATCH",
        "/v2/settings",
        Some(&json!({"peers":{"refreshAgentsSecs":10}})),
    );
    daemon
}

#[track_caller]
fn request(daemon: &Daemon, method: &str, path: &str, body: Option<&Value>) -> Value {
    let (status, value) = daemon.http(method, path, body).unwrap();
    assert!(
        (200..300).contains(&status),
        "{method} {path}: {status} {value}"
    );
    value
}

fn claim_owner(daemon: &Daemon, seed: u8) {
    let key = Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap();
    let challenge = request(daemon, "GET", "/v2/identity/challenge", None);
    let message = cutex::management::persons::signing_message(
        challenge["hostId"].as_str().unwrap(),
        challenge["nonce"].as_str().unwrap(),
        challenge["tokenId"].as_str().unwrap(),
    );
    let claim = json!({
        "nonce": challenge["nonce"], "publicKey": URL_SAFE_NO_PAD.encode(key.public_key()),
        "signature": URL_SAFE_NO_PAD.encode(key.sign(message.as_bytes())),
    });
    let result = request(daemon, "POST", "/v2/identity/claim", Some(&claim));
    assert_eq!(result["outcome"], "ownerKeyAdded");
}

fn pair(a: &Daemon, b: &Daemon) -> (String, String) {
    let invite = request(b, "POST", "/v2/peers/invites", Some(&json!({})));
    let result = request(
        a,
        "POST",
        "/v2/peers",
        Some(&json!({
            "code": invite["code"], "url": format!("http://127.0.0.1:{}", b.port)
        })),
    );
    let b_on_a = result["peer"]["instanceId"].as_str().unwrap().into();
    let a_on_b = request(b, "GET", "/v2/peers", None)["peers"][0]["instanceId"]
        .as_str()
        .unwrap()
        .into();
    (b_on_a, a_on_b)
}

fn view(daemon: &Daemon) -> Value {
    request(daemon, "GET", DIR, None)
}

fn enrollment(daemon: &Daemon, seed: u8) -> Value {
    let key = Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap();
    let public_key = URL_SAFE_NO_PAD.encode(key.public_key());
    let host = request(daemon, "GET", "/v2/host", None);
    let instance = host["instanceId"].as_str().unwrap();
    let message = format!("cutex-browser-identities-v1\n{instance}\n{public_key}");
    json!({"publicKey":public_key,"signature":URL_SAFE_NO_PAD.encode(key.sign(message.as_bytes()))})
}

fn register(daemon: &Daemon, seed: u8) -> Value {
    request(daemon, "POST", REGISTER, Some(&enrollment(daemon, seed)))
}

fn create(daemon: &Daemon, id: &str) -> Value {
    request(
        daemon,
        "POST",
        MUTATE,
        Some(&json!({
            "mutationId": uuid::Uuid::new_v4().to_string(), "id": id, "kind":"create",
            "name":"Fixture work", "color":"teal"
        })),
    )
}

#[track_caller]
fn wait_view(daemon: &Daemon, description: &str, matches: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(65);
    loop {
        let state = view(daemon);
        if matches(&state) {
            return state;
        }
        assert!(
            Instant::now() < deadline,
            "{description} on :{}: {state}",
            daemon.port
        );
        std::thread::sleep(Duration::from_millis(180));
    }
}

#[test]
fn browser_identity_sync_offline_delete_wins_and_opt_out_catches_up() {
    let mut a = start("bi-sync-a", None);
    let mut b = start("bi-sync-b", None);
    claim_owner(&a, 61);
    claim_owner(&b, 61);
    let (b_on_a, a_on_b) = pair(&a, &b);
    assert_eq!(view(&a)["desktopRegistered"], false);
    assert!(!a
        .home
        .config_dir
        .join("runtime/browser-identities")
        .exists());
    assert_eq!(register(&a, 61)["syncEnabled"], true);
    wait_view(&a, "remote desktop still unregistered", |v| {
        v["peers"][0]["state"] == "needsDesktop"
    });
    assert_eq!(register(&b, 61)["syncEnabled"], true);

    let features = request(&a, "GET", "/v2/capabilities", None);
    let feature_list = features["featureList"].as_array().unwrap();
    assert!(feature_list
        .iter()
        .any(|name| name == "browser-identity-sync-v1"));
    assert!(feature_list
        .iter()
        .any(|name| name == "browser-identity-look-v1"));
    let look = json!({"kind":"icon","icon":"briefcase"});
    let created = request(
        &a,
        "POST",
        MUTATE,
        Some(&json!({
            "kind":"create", "id":ID, "mutationId":uuid::Uuid::new_v4().to_string(),
            "name":"Fixture work", "color":"#09aef2", "look": look,
        })),
    );
    let ar = created["identities"][0]["revision"].as_u64().unwrap();
    let br = wait_view(&b, "replicated name, custom color and icon", |v| {
        let row = &v["identities"][0];
        row["id"] == ID
            && row["name"] == "Fixture work"
            && row["color"] == "#09aef2"
            && row["look"] == look
    })["identities"][0]["revision"]
        .as_u64()
        .unwrap();
    let receipt = wait_view(&a, "durable peer confirmation", |v| {
        v["peers"][0]["state"] == "synced"
    });
    assert_eq!(receipt["peers"][0]["instanceId"], b_on_a);
    assert_eq!(
        receipt["peers"][0]["confirmedRevision"],
        receipt["revision"]
    );
    assert!(receipt["peers"][0]["confirmedAt"].as_str().is_some());

    a.stop_management();
    request(
        &b,
        "POST",
        MUTATE,
        Some(&json!({
            "mutationId": uuid::Uuid::new_v4().to_string(), "kind":"update", "id":ID,
            "expectedRevision":br, "name":"Offline edit"
        })),
    );
    b.stop_management();
    a.start();
    let deletion = json!({"mutationId":uuid::Uuid::new_v4().to_string(),
        "kind":"delete","id":ID,"expectedRevision":ar});
    assert_eq!(
        request(&a, "POST", MUTATE, Some(&deletion))["deleted"][0]["id"],
        ID
    );
    a.restart();
    assert_eq!(
        request(&a, "POST", MUTATE, Some(&deletion))["deleted"][0]["id"],
        ID
    );
    b.start();
    let caught = wait_view(&b, "delete defeats offline update", |v| {
        v["deleted"][0]["id"] == ID && v["identities"].as_array().is_some_and(Vec::is_empty)
    });
    assert_eq!(caught["peers"][0]["instanceId"], a_on_b);
    let (status, error) = b
        .http(
            "POST",
            MUTATE,
            Some(&json!({
                "mutationId":uuid::Uuid::new_v4().to_string(),"kind":"update","id":ID,
                "expectedRevision":br,"color":"pink"
            })),
        )
        .unwrap();
    assert_eq!(status, 409);
    assert_eq!(error["error"]["code"], "identity_deleted");
    assert_eq!(view(&a)["deleted"][0]["id"], ID);

    assert_eq!(
        request(&b, "PUT", SETTINGS, Some(&json!({"enabled":false})))["syncEnabled"],
        false
    );
    wait_view(&a, "remote opt-out", |v| {
        v["peers"][0]["state"] == "disabled"
    });
    assert_eq!(register(&b, 61)["syncEnabled"], false);
    let only_b = "e781f66c";
    create(&b, only_b);
    assert!(view(&a)["identities"].as_array().unwrap().is_empty());
    assert_eq!(
        request(&b, "PUT", SETTINGS, Some(&json!({"enabled":true})))["syncEnabled"],
        true
    );
    wait_view(&a, "replication when remote opts back in", |v| {
        v["identities"][0]["id"] == only_b
    });
}

#[test]
fn browser_identity_sync_rejects_other_owners_and_unauthenticated_writes() {
    let a = start("bi-auth-a", None);
    let b = start("bi-auth-b", None);
    claim_owner(&a, 71);
    claim_owner(&b, 72);
    register(&a, 71);
    register(&b, 72);
    let (b_on_a, a_on_b) = pair(&a, &b);
    create(&b, ID);

    let credential = std::fs::read_to_string(
        a.home
            .config_dir
            .join(format!("runtime/peers/secrets/{b_on_a}.token")),
    )
    .unwrap();
    let (status, error) = http_request_with_headers(
        b.port,
        &credential,
        "POST",
        "/peer/v1/browser-identities",
        &[("X-Cutex-Peer-Instance", a_on_b)],
        Some(&json!({"owner":enrollment(&b, 72),"known":null})),
    )
    .unwrap();
    assert_eq!(status, 403);
    assert_eq!(error["code"], "browser_identity_peer_not_owner");
    // The key belongs to B, but its valid enrollment is for B and cannot
    // authorize a request on A's authenticated peer identity.
    let (status, error) = a.http("POST", REGISTER, Some(&enrollment(&b, 71))).unwrap();
    assert_eq!(status, 403);
    assert_eq!(
        error["error"]["code"],
        "browser_identity_owner_proof_invalid"
    );
    assert!(view(&a)["peers"].as_array().unwrap().is_empty());
    assert!(view(&a)["identities"].as_array().unwrap().is_empty());
    let (status, _) =
        http_request(a.port, "", "PUT", SETTINGS, Some(&json!({"enabled":false}))).unwrap();
    assert_eq!(status, 401);
    assert_eq!(view(&a)["syncEnabled"], true);
}

#[test]
fn browser_identity_sync_r296_peer_remains_paired_and_catches_up_after_upgrade() {
    let Some(old) = std::env::var_os("CUTEX_CROSSHOST_OLDER_DAEMON").map(PathBuf::from) else {
        eprintln!("set CUTEX_CROSSHOST_OLDER_DAEMON to an r296 binary for the mixed-version path");
        return;
    };
    let a = start("bi-mixed-new", None);
    let mut b = start("bi-mixed-r296", Some(old));
    claim_owner(&a, 81);
    claim_owner(&b, 81);
    let (b_on_a, _) = pair(&a, &b);
    register(&a, 81);
    let (status, _) = b.http("GET", DIR, None).unwrap();
    assert_eq!(status, 404);
    create(&a, ID);
    let old_view = wait_view(&a, "r296 remains paired with unsupported sync", |v| {
        v["peers"][0]["state"] == "unsupported"
    });
    assert_eq!(old_view["peers"][0]["instanceId"], b_on_a);
    assert!(old_view["peers"][0]["confirmedRevision"].is_null());
    let old_peers = request(&b, "GET", "/v2/peers", None);
    assert_eq!(old_peers["peers"].as_array().unwrap().len(), 1);

    b.options.executable = None;
    b.restart();
    assert_eq!(register(&b, 81)["syncEnabled"], true);
    wait_view(&b, "same r296 home after r297 startup", |v| {
        v["identities"][0]["id"] == ID
    });
    let caught = wait_view(&a, "upgraded peer confirms its directory", |v| {
        v["peers"][0]["state"] == "synced"
    });
    assert_eq!(caught["peers"][0]["instanceId"], b_on_a);
}

#[test]
fn browser_identity_sync_combined_quota_still_receives_the_last_page() {
    let a = start("bi-limit-a", None);
    let mut b = start("bi-limit-b", None);
    claim_owner(&a, 82);
    claim_owner(&b, 82);
    register(&a, 82);
    register(&b, 82);
    for id in 1..=90 {
        create(&a, &format!("{id:08x}"));
    }
    for id in 101..=160 {
        create(&b, &format!("{id:08x}"));
    }
    let (_, a_on_b) = pair(&a, &b);
    for daemon in [&a, &b] {
        wait_view(daemon, "combined directory and receipt", |v| {
            v["identities"].as_array().unwrap().len() == 150
                && v["peers"][0]["state"] == "limit"
                && v["peers"][0]["confirmedRevision"] == v["revision"]
        });
    }
    // Force the ask transport into a durable backoff in this stopped fixture.
    // The directory worker must still collect the tombstone on the last page.
    b.stop_management();
    let peer_file = b.home.config_dir.join("runtime/peers/peers.json");
    let mut stored: Value = serde_json::from_slice(&std::fs::read(&peer_file).unwrap()).unwrap();
    const BACKOFF: &str = "2099-01-01T00:00:00Z";
    stored["peers"][&a_on_b]["nextProbeAt"] = json!(BACKOFF);
    std::fs::write(&peer_file, serde_json::to_vec_pretty(&stored).unwrap()).unwrap();

    let id = "000000a0";
    let ar = view(&a)["identities"].as_array().unwrap().last().unwrap()["revision"].clone();
    request(
        &a,
        "POST",
        MUTATE,
        Some(&json!({
            "mutationId": uuid::Uuid::new_v4().to_string(), "kind":"delete", "id":id, "expectedRevision":ar
        })),
    );
    assert_eq!(
        view(&a)["deleted"][0]["requiresLocalCleanupConfirmation"],
        false
    );
    b.start();
    assert_eq!(
        request(&b, "GET", "/v2/peers", None)["peers"][0]["nextProbeAt"],
        BACKOFF
    );
    let received = wait_view(&b, "over-quota host gets a last-page tombstone", |v| {
        v["deleted"][0]["id"] == id
    });
    assert_eq!(
        received["deleted"][0]["requiresLocalCleanupConfirmation"],
        true
    );
    assert_eq!(received["identities"].as_array().unwrap().len(), 149);
}

//! Two real private daemons, one loopback connection, no provider calls.
use super::{auto, find_id, wait_delegation_turn, ASK_PREFIXES, LOOSE};
use crate::daemon::{http_request_with_headers, pair_peers, Daemon, PeerPair};
use crate::fake_runtime::Kind;
use crate::world::{World, WorldSpec};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::{Duration, Instant};

const DEADLINE: Duration = Duration::from_secs(40);

fn world(name: &str, previous: Option<PathBuf>) -> World {
    let mut spec = WorldSpec::new(&[Kind::Codex])
        .bus()
        .persistent(0)
        .script(0, auto(700));
    spec.options.peers = true;
    spec.options.executable = previous;
    World::start(name, spec)
}

#[track_caller]
fn request(daemon: &Daemon, method: &str, path: &str, body: Option<&Value>) -> Value {
    let (status, value) = daemon
        .http(method, path, body)
        .expect("private Management HTTP");
    assert!(
        (200..300).contains(&status),
        "{method} {path}: {status} {value}"
    );
    value
}

fn ask(daemon: &Daemon, id: &str) -> Option<Value> {
    let (status, value) = daemon.http("GET", &format!("/v2/asks/{id}"), None).unwrap();
    match status {
        404 => None,
        200 => Some(value["ask"].clone()),
        status => panic!("read private ask: {status} {value}"),
    }
}

fn wait_ask(daemon: &Daemon, id: &str, predicate: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + DEADLINE;
    loop {
        let view = ask(daemon, id);
        if let Some(view) = &view {
            if predicate(view) {
                return view.clone();
            }
        }
        assert!(
            Instant::now() < deadline,
            "ask {id} on {} did not settle: {view:?}",
            daemon.port
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn wait_receipt(daemon: &Daemon, id: &str, expected: &str) -> Value {
    wait_ask(daemon, id, |view| {
        view["crossHost"]["receipt"]["state"] == expected
    })
}

fn source_ask(target: &World, pair: &PeerPair, action: &str) -> Value {
    json!({
        "target": format!("{}@{}", target.sid(0), pair.receiver_label),
        "title": action,
        "text": "Private coordination fixture",
        "notify": "passive",
        "action_id": action,
    })
}

fn delegate(source: &World, args: &Value) -> Value {
    let mut result = source
        .mcp(0, "agent_delegate", args.clone())
        .expect("source delegate tool");
    let deadline = Instant::now() + DEADLINE;
    while result["status"] == "running" {
        assert!(
            Instant::now() < deadline,
            "delegate tool still running: {result}"
        );
        std::thread::sleep(Duration::from_millis(100));
        result = source
            .mcp(
                0,
                "action_status",
                json!({
                    "tool": "agent_delegate", "action_id": args["action_id"],
                }),
            )
            .expect("source action status");
    }
    result.get("result").cloned().unwrap_or(result)
}

fn ask_id(source: &World, result: &Value) -> String {
    assert_eq!(result["ok"], true, "{result}");
    let id = find_id(result, ASK_PREFIXES).unwrap_or_else(|| panic!("missing ask id: {result}"));
    let prefix = match id.strip_prefix("delegation-") {
        Some(suffix) => format!("ask-{suffix}"),
        None => id,
    };
    let page = request(&source.daemon, "GET", "/v2/asks", None);
    let mut matching = page["asks"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|ask| ask["askId"].as_str())
        .filter(|id| id.starts_with(&prefix));
    let id = matching
        .next()
        .unwrap_or_else(|| panic!("no owner record for {prefix}: {page}"));
    assert!(matching.next().is_none(), "ambiguous fixture id {prefix}");
    id.to_string()
}

fn pause(target: &World) {
    target
        .daemon
        .cutex(target.sid(0), "cutex/asks/pause", json!({}))
        .unwrap();
}

fn resume(target: &World) {
    target
        .daemon
        .cutex(target.sid(0), "cutex/asks/resume", json!({}))
        .unwrap();
}

fn register_member(world: &World, name: &str) {
    register_member_at(world, name, 0);
}

fn register_member_at(world: &World, name: &str, member: usize) {
    // The generic fake runtime fixture seeds a persistent session without a
    // roster row. Import through the same reviewed Human endpoint as desktop.
    let candidates = request(
        &world.daemon,
        "GET",
        "/v2/agent-management/durable-candidates",
        None,
    );
    let candidate = candidates
        .as_array()
        .unwrap()
        .iter()
        .find(|candidate| candidate["cutex_session_id"] == world.sid(member))
        .expect("fixture agent candidate");
    let formal_name = candidate["formal_name"].as_str().unwrap_or(name);
    let imported = request(
        &world.daemon,
        "POST",
        "/v2/agent-management/durable-import",
        Some(&json!({
            "action_id": format!("{name}-import"), "candidate": candidate,
            "confirmed_formal_name": formal_name, "assignment": null, "detach": null,
        })),
    );
    assert_eq!(imported["complete"], true, "{imported}");
}

fn project_member(world: &World, project: &str) {
    project_member_at(world, project, 0, true);
}

fn project_member_at(world: &World, project: &str, member: usize, create: bool) {
    register_member_at(world, &format!("{project}-{member}"), member);

    let path = "/v2/agent-management/project-mutations";
    let schema = "cutex/human-management-project-mutation/v1";
    if create { request(
        &world.daemon,
        "POST",
        path,
        Some(&json!({
            "schema": schema,
            "action_id": format!("{project}-create"),
            "project_id": project,
            "operation": {"kind": "create_project", "presentation": {
                "display_name": project, "badge_label": "XH", "color": "blue",
            }},
        })),
    ); }
    request(
        &world.daemon,
        "POST",
        path,
        Some(&json!({
            "schema": schema,
            "action_id": format!("{project}-add-{member}"),
            "project_id": project,
            "operation": {"kind": "add_member", "cutex_session_id": world.sid(member)},
        })),
    );
}

fn open_routes(world: &World, project: &str) {
    let path = format!("/v2/projects/{project}/delegation-policy");
    let current = request(&world.daemon, "GET", &path, None);
    request(
        &world.daemon,
        "PUT",
        &path,
        Some(&json!({
            "actionId": format!("{project}-open"),
            "expectedRevision": current["revision"],
            "memberMode": "open",
        })),
    );
}

#[test]
fn crosshost_phase1_distinguishes_source_and_destination_routing() {
    let a = world("xh-policy-a", None);
    let b = world("xh-policy-b", None);
    project_member(&a, "project-xh-a");
    let pair = pair_peers(&a.daemon, &b.daemon, b.sid(0));
    let routed = |args: &Value| {
        let deadline = Instant::now() + DEADLINE;
        loop {
            let result = delegate(&a, args);
            if result["code"] != "routing_authority_busy" || result["status"] != "no_write" {
                return result;
            }
            // The source authority fence can be held during a lifecycle transition.
            // A no-write receipt permits retrying this exact action ID.
            assert!(Instant::now() < deadline, "source authority stayed busy: {result}");
            std::thread::sleep(Duration::from_millis(100));
        }
    };
    let source_refused = routed(&source_ask(&b, &pair, "xh-source-refused"));
    assert_eq!(
        source_refused["code"], "delegation_cross_host_source_routing_refused",
        "{source_refused}"
    );
    assert_eq!(source_refused["status"], "no_write", "{source_refused}");
    assert_eq!(
        source_refused["crossHost"]["receipt"]["reason"],
        "sourceRoutingRefused"
    );
    assert_eq!(
        source_refused["crossHost"]["peer"]["instanceId"],
        pair.receiver_on_sender
    );
    assert!(request(&a.daemon, "GET", "/v2/asks", None)["asks"]
        .as_array()
        .unwrap()
        .is_empty());

    open_routes(&a, "project-xh-a");
    project_member(&b, "project-xh-b");
    let refused = ask_id(
        &a,
        &routed(&source_ask(&b, &pair, "xh-destination-refused")),
    );
    let view = wait_receipt(&a.daemon, &refused, "failed");
    assert_eq!(
        view["crossHost"]["receipt"]["reason"],
        "destinationRoutingRefused"
    );
    assert_eq!(
        view["remote"]["lastError"],
        "delegation_cross_host_destination_routing_refused"
    );
    assert!(
        ask(&b.daemon, &refused).is_none(),
        "destination must leave no ask on refusal"
    );

    open_routes(&b, "project-xh-b");
    pause(&b);
    let accepted = ask_id(&a, &routed(&source_ask(&b, &pair, "xh-after-refusal")));
    wait_receipt(&a.daemon, &accepted, "deliveredToPeer");

    // The paused target already has the earlier delegation in queue. The
    // destination's ordinary "busy" refusal crosses the generic error path.
    let mut busy_args = source_ask(&b, &pair, "xh-target-busy");
    busy_args["if_busy"] = json!("fail");
    let busy = ask_id(&a, &routed(&busy_args));
    let busy_view = wait_receipt(&a.daemon, &busy, "failed");
    assert_eq!(busy_view["remote"]["lastError"], "peer_request_failed");
    assert_eq!(
        busy_view["crossHost"]["receipt"]["reason"],
        "peerRejectedRequest"
    );
    assert!(ask(&b.daemon, &busy).is_none());

    b.finish(LOOSE);
    a.finish(LOOSE);
}

#[test]
fn crosshost_phase1_disconnect_reconnect_and_replay() {
    let mut a = world("xh-send", None);
    let mut b = world("xh-recv", None);
    let pair = pair_peers(&a.daemon, &b.daemon, b.sid(0));
    pause(&b);
    let args = source_ask(&b, &pair, "xh-replay");
    let id = ask_id(&a, &delegate(&a, &args));
    let outgoing = wait_receipt(&a.daemon, &id, "deliveredToPeer");
    assert_eq!(
        outgoing["crossHost"]["peer"]["instanceId"],
        pair.receiver_on_sender
    );
    assert_eq!(outgoing["crossHost"]["peer"]["label"], pair.receiver_label);
    assert!(outgoing["crossHost"]["receipt"]["confirmedAt"].is_string());
    let inbound = wait_receipt(&b.daemon, &id, "deliveredToPeer");
    assert_eq!(inbound["crossHost"]["direction"], "inbound");
    assert_eq!(
        inbound["crossHost"]["peer"]["instanceId"],
        pair.sender_on_receiver
    );
    assert_ne!(pair.sender_on_receiver, pair.receiver_on_sender);

    b.daemon.stop_management();
    assert!(
        b.daemon.http("GET", "/v2/host", None).is_err(),
        "fixture destination must be disconnected"
    );
    let held = ask(&a.daemon, &id).unwrap();
    assert_eq!(
        held["crossHost"]["receipt"]["state"], "deliveredToPeer",
        "disconnect must preserve the last positive receipt"
    );
    assert_eq!(
        ask_id(&a, &delegate(&a, &args)),
        id,
        "replay must return the original source id while disconnected"
    );
    a.daemon.restart();
    a.daemon.wait_connected(a.sid(0), DEADLINE);
    assert_eq!(
        ask_id(&a, &delegate(&a, &args)),
        id,
        "source restart must retain the action binding"
    );

    b.daemon.restart();
    b.daemon.wait_connected(b.sid(0), DEADLINE);
    resume(&b);
    wait_delegation_turn(&b, 0);
    let accepted = wait_receipt(&a.daemon, &id, "accepted");
    assert_eq!(
        accepted["crossHost"]["peer"]["instanceId"],
        pair.receiver_on_sender
    );
    assert_eq!(ask_id(&a, &delegate(&a, &args)), id);
    let rows = request(
        &b.daemon,
        "GET",
        &format!("/v2/asks?peer={}", pair.sender_on_receiver),
        None,
    );
    let rows = rows["asks"].as_array().expect("destination ask list");
    assert_eq!(
        rows.iter()
            .filter(|row| row["title"] == "xh-replay")
            .count(),
        1,
        "{rows:?}"
    );
    assert_eq!(
        rows.iter().find(|row| row["title"] == "xh-replay").unwrap()["askId"],
        id
    );
    b.finish(LOOSE);
    a.finish(LOOSE);
}

fn peer_secret(source: &Daemon, destination: &str) -> String {
    std::fs::read_to_string(
        source
            .home
            .root
            .join(".cutex/runtime/peers/secrets")
            .join(format!("{destination}.token")),
    )
    .expect("fixture peer credential")
    .trim()
    .to_string()
}

fn hello(target: &Daemon, caller: &str, secret: &str) -> (u16, Value) {
    http_request_with_headers(
        target.port,
        secret,
        "GET",
        "/peer/v1/hello",
        &[("X-Cutex-Peer-Instance", caller.to_string())],
        None,
    )
    .expect("private peer hello")
}

#[test]
fn crosshost_phase1_remove_and_repair_replaces_credentials() {
    let a = world("xh-rkey-a", None);
    let b = world("xh-rkey-b", None);
    let first = pair_peers(&a.daemon, &b.daemon, b.sid(0));
    let old_secret = peer_secret(&a.daemon, &first.receiver_on_sender);
    assert_eq!(
        hello(&b.daemon, &first.sender_on_receiver, &old_secret).0,
        200
    );

    pause(&b);
    let id = ask_id(
        &a,
        &delegate(&a, &source_ask(&b, &first, "xh-before-rotation")),
    );
    wait_receipt(&a.daemon, &id, "deliveredToPeer");
    request(
        &a.daemon,
        "DELETE",
        &format!("/v2/peers/{}", first.receiver_on_sender),
        None,
    );
    let failed = wait_receipt(&a.daemon, &id, "failed");
    assert_eq!(failed["crossHost"]["receipt"]["reason"], "peerRemoved");
    assert_eq!(
        hello(&b.daemon, &first.sender_on_receiver, &old_secret).0,
        401
    );
    request(
        &b.daemon,
        "DELETE",
        &format!("/v2/peers/{}", first.sender_on_receiver),
        None,
    );

    let replacement = pair_peers(&a.daemon, &b.daemon, b.sid(0));
    assert_eq!(replacement.receiver_on_sender, first.receiver_on_sender);
    assert_eq!(replacement.sender_on_receiver, first.sender_on_receiver);
    let new_secret = peer_secret(&a.daemon, &replacement.receiver_on_sender);
    assert!(
        old_secret != new_secret,
        "pairing must issue a new fixture credential"
    );
    assert_eq!(
        hello(&b.daemon, &replacement.sender_on_receiver, &old_secret).0,
        401
    );
    assert_eq!(
        hello(&b.daemon, &replacement.sender_on_receiver, &new_secret).0,
        200
    );
    let next = ask_id(
        &a,
        &delegate(&a, &source_ask(&b, &replacement, "xh-after-rotation")),
    );
    assert_ne!(next, id);
    wait_receipt(&a.daemon, &next, "deliveredToPeer");
    assert_eq!(
        ask(&a.daemon, &id).unwrap()["crossHost"]["receipt"]["reason"],
        "peerRemoved"
    );
    b.finish(LOOSE);
    a.finish(LOOSE);
}

fn older_executable() -> PathBuf {
    let executable = PathBuf::from(
        std::env::var_os("CUTEX_CROSSHOST_OLDER_DAEMON")
            .expect("set the absolute path of a verified older cutex executable"),
    );
    assert!(executable.is_absolute() && executable.is_file());
    executable
}

#[test]
#[ignore = "requires a separately verified pre-feature cutex executable via CUTEX_CROSSHOST_OLDER_DAEMON"]
fn crosshost_phase1_new_source_to_older_destination() {
    let a = world("xh-new", None);
    let b = world("xh-prev", Some(older_executable()));
    let older_build = request(&b.daemon, "GET", "/v2/host", None);
    eprintln!("older peer build: {}", older_build["cutexBuild"]);
    let capabilities = request(&b.daemon, "GET", "/v2/capabilities", None);
    assert_ne!(
        capabilities["features"]["peerDeliveryReceiptsV1"], true,
        "fixture must predate these receipts"
    );
    let pair = pair_peers(&a.daemon, &b.daemon, b.sid(0));
    pause(&b);
    let args = source_ask(&b, &pair, "xh-older-compatible");
    let id = ask_id(&a, &delegate(&a, &args));
    let view = wait_receipt(&a.daemon, &id, "deliveredToPeer");
    assert_eq!(
        view["crossHost"]["peer"]["instanceId"],
        pair.receiver_on_sender
    );
    assert!(ask(&b.daemon, &id).unwrap().get("crossHost").is_none());
    assert_eq!(ask_id(&a, &delegate(&a, &args)), id);
    project_member(&b, "project-xh-older");
    let denied = ask_id(
        &a,
        &delegate(&a, &source_ask(&b, &pair, "xh-older-refused")),
    );
    let view = wait_receipt(&a.daemon, &denied, "failed");
    assert_eq!(
        view["crossHost"]["receipt"]["reason"],
        "peerRefusedUnspecified"
    );
    assert_eq!(
        view["remote"]["lastError"],
        "peer_create_refused_unspecified"
    );
    assert!(ask(&b.daemon, &denied).is_none());
    b.finish(LOOSE);
    a.finish(LOOSE);
}

#[test]
#[ignore = "requires a separately verified pre-feature daemon and its matching cutex-mcp executable"]
fn crosshost_phase1_older_source_to_new_destination() {
    let executable = older_executable();
    let facade = executable.with_file_name(format!("cutex-mcp{}", std::env::consts::EXE_SUFFIX));
    assert!(
        facade.is_file(),
        "matching older MCP facade: {}",
        facade.display()
    );
    let mut a = world("xh-prev-src", Some(executable));
    a.daemon.options.mcp_executable = Some(facade);
    let b = world("xh-new-dst", None);
    assert_ne!(
        request(&a.daemon, "GET", "/v2/capabilities", None)["features"]["peerDeliveryReceiptsV1"],
        true
    );

    let pair = pair_peers(&a.daemon, &b.daemon, b.sid(0));
    pause(&b);
    let args = source_ask(&b, &pair, "xh-old-source");
    let id = ask_id(&a, &delegate(&a, &args));
    let delivered = wait_receipt(&b.daemon, &id, "deliveredToPeer");
    assert_eq!(delivered["crossHost"]["direction"], "inbound");
    assert_eq!(
        delivered["crossHost"]["peer"]["instanceId"],
        pair.sender_on_receiver
    );
    let old_mirror = wait_ask(&a.daemon, &id, |ask| ask["remote"]["syncState"] == "synced");
    assert_eq!(old_mirror["remote"]["peerId"], pair.receiver_on_sender);
    assert!(old_mirror.get("crossHost").is_none());
    assert_eq!(ask_id(&a, &delegate(&a, &args)), id);

    resume(&b);
    wait_receipt(&b.daemon, &id, "accepted");
    b.finish(LOOSE);
    a.finish(LOOSE);
}

#[test]
#[ignore = "seeded only by a private two-daemon test"]
fn pa_communications_seed_helper() {
    let Some(raw) = std::env::var_os("CUTEX_PA_COMMUNICATIONS_TEST_SEED") else {
        return;
    };
    let seed: Value = serde_json::from_str(&raw.to_string_lossy()).unwrap();
    let store = cutex::personal_assistants::Store::open_default().unwrap();
    let row = store.begin("owner", "cross-host-pa-fixture", cutex::personal_assistants::Config {
        name:seed["name"].as_str().unwrap().into(),profile:"fixture".into(),
        home_instance_id:seed["instanceId"].as_str().unwrap().into(),project_ids:Default::default(),
    }, |_|Ok(())).unwrap();
    let session = seed["sessionId"].as_str().unwrap();
    let mut sessions = cutex::session::store::load_cutex_session_store().unwrap();
    sessions.sessions.get_mut(session).unwrap().creation_action =
        Some(format!("human-agent:personal-assistant-{}", row.id));
    cutex::session::store::save_cutex_session_store(&sessions).unwrap();
    store.bind(&row.id,session).unwrap();
    if seed["projectAdmin"] == true {
        use cutex::personal_assistants::{Grants, Tier, Update};
        let bound = store.get(&row.id).unwrap();
        store.configure("owner", &row.id, "fixture-project-admin", bound.revision,
            &Update::Grants { grants: Grants { tier: Tier::ProjectAdmin, ..Grants::default() } }, |_| Ok(())).unwrap();
    }
    println!("PA_COMMUNICATIONS_FIXTURE={}",row.id);
}

fn pa_instance(app:&World) -> String {
    request(&app.daemon,"GET","/v2/capabilities",None)["instanceId"].as_str().unwrap().to_owned()
}

fn pa_seed(app:&World,name:&str,instance:&str) -> String {
    pa_seed_with_tier(app, name, instance, false)
}

fn pa_seed_with_tier(app:&World,name:&str,instance:&str,project_admin:bool) -> String {
        let executable=std::env::current_exe().unwrap();
        let output=app.daemon.command_for(executable.to_str().unwrap(),&[
            "--exact","crosshost_receipts::pa_communications_seed_helper","--ignored","--nocapture","--test-threads=1",
        ]).env("CUTEX_PA_COMMUNICATIONS_TEST_SEED",json!({
            "sessionId":app.sid(0),"instanceId":instance,"name":name,"projectAdmin":project_admin,
        }).to_string()).output().unwrap();
        assert!(output.status.success(),"fixture seed: {}",String::from_utf8_lossy(&output.stderr));
        String::from_utf8_lossy(&output.stdout).lines()
            .find_map(|line|line.split_once("PA_COMMUNICATIONS_FIXTURE=").map(|(_,id)|id.to_owned()))
            .expect("private PA fixture id")
}

fn pa_pair(source:&World,target:&World,origin:&str,destination:&str) {
    let invite=request(&target.daemon,"POST","/v2/peers/invites",Some(&json!({"sameOwnerInstanceId":origin})));
    let pairing=request(&source.daemon,"POST","/v2/peers",Some(&json!({
        "code":invite["code"],"url":format!("http://127.0.0.1:{}",target.daemon.port),
        "sameOwnerInstanceId":destination,
    })));
    let epoch=&pairing["peer"]["ownerPairEpoch"];
    assert!(epoch.is_string());
    for (app, peer) in [(source,destination),(target,origin)] {
        request(&app.daemon,"POST",&format!("/v2/peers/{peer}/confirm-owner-pair"),Some(&json!({"epoch":epoch})));
    }
}

fn pa_call(app:&World, tool:&str, args:Value) -> Value {
    let response = app.mcp_as_agent(0,tool,args).unwrap();
    response.get("result").cloned().unwrap_or(response)
}

#[test]
fn pa_project_roles_cross_host_operator_changes_require_exact_owner_approval() {
    let home = world("roles-home", None);
    let destination = World::start("roles-target", {
        let mut spec = WorldSpec::new(&[Kind::Codex, Kind::Codex]).bus()
            .persistent(0).persistent(1).script(0, auto(700)).script(1, auto(700));
        spec.options.peers = true;
        spec
    });
    let home_id = pa_instance(&home);
    let destination_id = pa_instance(&destination);
    let assistant_id = pa_seed_with_tier(&home, "Private Roles PA", &home_id, true);
    let assistant_path = format!("/v2/personal-assistants/{assistant_id}");
    let assistant = request(&home.daemon, "GET", &assistant_path, None)["assistant"].clone();
    project_member(&home, assistant["coordinationProjectId"].as_str().unwrap());
    let project = "roles-fixture-project";
    project_member_at(&destination, project, 0, true);
    project_member_at(&destination, project, 1, false);
    request(&destination.daemon, "POST", "/v2/agent-management/project-mutations", Some(&json!({
        "schema":"cutex/human-management-project-mutation/v1", "action_id":"fixture-roles-assign",
        "project_id":project, "operation":{"kind":"assign_director","cutex_session_id":destination.sid(0)},
    })));
    pa_pair(&home, &destination, &home_id, &destination_id);
    let reference = json!({"instanceId":destination_id,"projectId":project});
    let rules_path = format!("{assistant_path}/project-rules");
    let view = request(&home.daemon, "GET", &rules_path, None);
    let mut rules = view["rules"].as_array().unwrap().clone();
    rules.push(json!({"id":"fixture-roles-scope","scope":{"kind":"project","ref":reference},
        "effect":"include","role":"confirmForYou"}));
    let mut change = json!({"actionId":"fixture-roles-scope","expectedRevision":view["revision"],
        "expectedDirectoryRevision":view["directoryRevision"],"expectedCatalogRevision":view["catalogRevision"],
        "rules":rules});
    if view["mode"] == "reviewRequired" {
        change["migrationDigest"] = request(&home.daemon, "POST", &format!("{rules_path}/preview"),
            Some(&json!({"rules":rules})))["migrationDigest"].clone();
    }
    request(&home.daemon, "PUT", &rules_path, Some(&change));
    let assistant_rev = request(&home.daemon, "GET", &assistant_path, None)["assistant"]["revision"].clone();
    let read_project = || {
        let until = Instant::now() + DEADLINE;
        loop {
            let project = pa_call(&home, "pa_project_read", json!({"projectRef":reference}));
            if project["operatorGrantRevision"].is_u64() { break project }
            assert!(Instant::now() < until, "{project}");
            std::thread::sleep(Duration::from_millis(200));
        }
    };
    let submit = |value:Value| pa_call(&home, "pa_project_roles", value);
    let approve = |args:Value| {
        let pending = submit(args.clone());
        assert_eq!(pending["state"], "approvalRequired", "{pending}");
        let id = pending["approvalId"].as_str().unwrap();
        request(&home.daemon, "POST", &format!("/v2/approvals/{id}/approve"), Some(&json!({})));
        let until = Instant::now() + DEADLINE;
        loop {
            let replay = submit(args.clone());
            if replay["state"] == "applied" { break replay; }
            assert_ne!(replay["execution"]["state"], "blocked", "{replay}");
            assert!(Instant::now() < until, "{replay}");
            std::thread::sleep(Duration::from_millis(200));
        }
    };
    for (operation, expected) in [("grantOperator", 0), ("revokeOperator", 1)] {
        let before = read_project();
        assert_eq!(before["operatorGrantRevision"], expected);
        let args = json!({"actionId":format!("fixture-roles-{operation}"), "projectRef":reference,
            "expectedAssistantRevision":assistant_rev, "expectedProjectRevision":before["revision"],
            "expectedAuthorityEpoch":before["director"]["epoch"], "operation":{
                "kind":operation,"operatorSessionId":destination.sid(1),"expectedGrantRevision":expected
            }});
        let pending = submit(args.clone());
        assert_eq!(pending["state"], "approvalRequired", "{pending}");
        assert_eq!(read_project()["operatorGrantRevision"], expected);
        approve(args);
        assert_eq!(read_project()["operatorGrantRevision"], expected + 1);
    }
    let project_view = read_project();
    assert!(project_view["operatorSessionIds"].as_array().unwrap().is_empty());
    let rotation = approve(json!({
        "actionId":"fixture-roles-rotate","projectRef":reference,
        "expectedAssistantRevision":assistant_rev,"expectedProjectRevision":project_view["revision"],
        "expectedAuthorityEpoch":project_view["director"]["epoch"],"operation":{
            "kind":"replaceDirector","directorSessionId":destination.sid(0),
            "predecessor":"member","successorName":"Private Successor"
        }
    }));
    let rotation_id = rotation["execution"]["receipt"]["rotation"]["rotationId"].as_str()
        .unwrap_or_else(|| panic!("rotation receipt missing: {rotation}"));
    let view = request(&destination.daemon, "GET", &format!("/v2/director-rotations/{rotation_id}"), None);
    assert_eq!(view["rotation"]["predecessor"]["cutexSessionId"], destination.sid(0));
    destination.finish(LOOSE);
    home.finish(LOOSE);
}

#[test]
fn paired_assistants_forward_owner_image_with_version_pinned_grant() {
    let fixture = |name:&str| {
        let mut spec = WorldSpec::new(&[Kind::Codex]).bus().persistent(0).script(0,auto(700));
        spec.options.test_host_name = Some(name.into());
        spec.options.peers = true;
        let mut home = crate::daemon::PrivateHome::create(name);
        home.workspace=home.root.join("shared-workspace");
        std::fs::create_dir_all(&home.workspace).unwrap();
        World::start_in(name,spec,home)
    };
    let source = fixture("pa-image-source");
    let target = fixture("pa-image-target");
    register_member(&source,"image-sender");
    register_member(&target,"image-recipient");
    let path = source.daemon.home.workspace.join("shared.gif");
    let mut bytes = b"GIF89a".to_vec();
    bytes.resize(70_000,42);
    std::fs::write(&path,&bytes).unwrap();
    let published = source.mcp_as_agent(0,"artifact_publish",json!({"path":path})).unwrap();
    let artifact = published["artifact_id"].as_str().unwrap_or_else(||panic!("could not publish image fixture: {published}"));
    let origin = pa_instance(&source);
    let destination = pa_instance(&target);
    let a = pa_seed(&source,"Source PA",&origin);
    let b = pa_seed(&target,"Recipient PA",&destination);
    pa_pair(&source,&target,&origin,&destination);
    let intent = json!({"chipId":"image-artifact","recipient":{"hostId":"pa-image-target","sessionId":target.sid(0)},
        "resource":{"kind":"artifact","hostId":"pa-image-source","artifactId":artifact,"version":1},
        "rights":["read"],"duration":"untilRevoked"});
    let prepared = request(&source.daemon,"POST","/v2/mention-grants/prepare",Some(&json!({
        "actionId":"prepare-image","messageId":"recipient-grant","intent":intent})));
    target.submit(0,"recipient-grant","auto",json!({"mentionGrants":{"version":1,"items":[{
        "intent":intent,"preparationId":prepared["preparationId"]}]}})).unwrap();
    let until=Instant::now()+DEADLINE;
    let grant=loop {
        let status=request(&target.daemon,"GET","/v2/mention-grants/submissions/recipient-grant",None);
        if let Some(id)=status["grantIds"][0].as_str(){break id.to_owned();}
        assert!(Instant::now()<until,"grant not activated: {status}");
        std::thread::sleep(Duration::from_millis(150));
    };
    request(&source.daemon,"GET",&format!("/v2/personal-assistants/{a}/communications"),None);
    let submitted=source.submit(0,"pa-owner-image","auto",json!({"input":[
        {"type":"text","text":"Share this image."},{"type":"localImage","path":path}]})).unwrap();
    let reference=submitted["attachmentRefs"][0]["ref"].as_str().expect("accepted image");
    std::fs::remove_file(path).unwrap();
    let input=json!({"actionId":"image-note","target":{"instanceId":destination,"assistantId":b},"kind":"note",
        "text":"Image for your inbox.","attachments":[{"hostId":"pa-image-source","artifactId":artifact,
        "version":1,"grantId":grant,"ownerImageRef":reference}]});
    let mut wrong_version=input.clone();
    wrong_version["actionId"]=json!("wrong-version");
    wrong_version["attachments"][0]["version"]=json!(2);
    let denied=pa_call(&source,"pa_communication_send",wrong_version);
    assert!(denied.get("communicationId").is_none() && denied["code"].is_string(),"{denied}");
    let sent=pa_call(&source,"pa_communication_send",input.clone());
    let id=sent["communicationId"].as_str().unwrap_or_else(||panic!("image not queued: {sent}"));
    assert_eq!(pa_call(&source,"pa_communication_send",input.clone())["communicationId"],id);
    let until=Instant::now()+DEADLINE;
    loop {
        let received=pa_call(&target,"pa_communication_read",json!({"communicationId":id}));
        if received["receipt"]["state"]=="delivered" {
            assert_eq!(received["ownerImages"][0]["attachmentRef"],reference);
            assert_eq!(received["ownerImages"][0]["size"],bytes.len());
            assert_eq!(received["ownerImages"][0]["sha256"],cutex::asks::sha256_hex(&bytes));
            break;
        }
        assert!(Instant::now()<until,"image missing: {received}");
        std::thread::sleep(Duration::from_millis(150));
    }
    // Simulate the capability record produced by pairing with an older daemon.
    let peer_store = cutex::peers::store::Store::at(source.daemon.home.config_dir.join("runtime/peers"));
    peer_store.with(|state| {
        let peer = state.peers.get_mut(&destination).expect("paired image target");
        peer.negotiated_features.retain(|name| name != "owner-image-forward.v2");
        Ok(())
    }).unwrap();
    let mut legacy = input;
    legacy["actionId"] = json!("legacy-image-note");
    let mut invalid = legacy.clone();
    invalid["actionId"] = json!("legacy-wrong-version");
    invalid["attachments"][0]["version"] = json!(2);
    let denied = pa_call(&source, "pa_communication_send", invalid);
    assert!(denied.get("communicationId").is_none() && denied["code"].is_string(), "{denied}");
    let sent = pa_call(&source, "pa_communication_send", legacy);
    let legacy_id = sent["communicationId"].as_str().expect("authorized text fallback");
    let until = Instant::now() + DEADLINE;
    loop {
        let read = pa_call(&target, "pa_communication_read", json!({"communicationId":legacy_id}));
        if read["receipt"]["state"] == "delivered" {
            assert_eq!(read["text"], "Image for your inbox.\n[image_unavailable reason=recipient_host_unsupported] The receiving host cannot accept this image.");
            assert!(!read.to_string().contains(reference));
            assert!(!read.to_string().contains(&grant));
            break;
        }
        assert!(Instant::now() < until, "missing text fallback: {read}");
        std::thread::sleep(Duration::from_millis(150));
    }
    let grant_path=format!("/v2/mention-grants/{grant}");
    let detail=request(&target.daemon,"GET",&grant_path,None);
    request(&target.daemon,"POST",&format!("{grant_path}/revoke"),Some(&json!({
        "actionId":"revoke-received-image","expectedRevision":detail["revision"]})));
    let removed=pa_call(&target,"pa_communication_read",json!({"communicationId":id}));
    assert_eq!(removed["ownerImages"],json!([]),"{removed}");

    let private_db = |app: &World| {
        let path = app.daemon.home.config_dir.join("runtime/personal-assistants/assistants-v1.sqlite3");
        let db = rusqlite::Connection::open(path).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        db
    };
    let source_db = private_db(&source);
    // Restore just the sender's pre-acknowledgement state. The receiver has
    // already committed, and the artifact grant has since been revoked.
    assert_eq!(source_db.execute(
        "UPDATE pa_communication_messages SET body=json_set(body,'$.state','final','$.revision',1)
         WHERE id=?1 AND json_extract(body,'$.state')='delivered'", [id]).unwrap(), 1);
    let until = Instant::now() + DEADLINE;
    loop {
        let read = pa_call(&source, "pa_communication_read", json!({"communicationId":id}));
        if read["receipt"]["state"] == "delivered" { break; }
        assert!(Instant::now() < until, "sender did not recover the committed receipt: {read}");
        std::thread::sleep(Duration::from_millis(150));
    }
    let target_db = private_db(&target);
    let stored: Vec<Vec<u8>> = target_db.prepare(
        "SELECT bytes FROM pa_delivered_owner_images WHERE recipient=?1 AND communication=?2"
    ).unwrap().query_map(rusqlite::params![target.sid(0),id], |row| row.get(0))
        .unwrap().collect::<rusqlite::Result<_>>().unwrap();
    assert_eq!(stored.len(), 1);
    assert!(stored[0] == bytes, "received image differs from the submitted snapshot");
}

#[test]
fn pa_communications_two_daemons_deliver_once_and_revoke_queued_direction() {
    let source = world("pc-a", None);
    let mut target = world("pc-b", None);
    let origin = pa_instance(&source);
    let destination = pa_instance(&target);
    let a=pa_seed(&source,"Sender PA",&origin);
    let b=pa_seed(&target,"Recipient PA",&destination);
    pa_pair(&source,&target,&origin,&destination);
    let settings=format!("/v2/personal-assistants/{a}/communications");
    let input = |action:&str,text:&str| json!({
        "actionId":action,"target":{"instanceId":destination,"assistantId":b},"kind":"request","text":text,
    });
    let send = |app:&World,args:Value| pa_call(app,"pa_communication_send",args);
    let first=input("cross-pa-first","admitted on the destination");
    let queued=send(&source,first.clone());
    let id=queued["communicationId"].as_str().unwrap_or_else(||panic!("no queued communication id: {queued}")).to_owned();
    assert_eq!(send(&source,first)["communicationId"],id);
    let read = |app:&World,id:&str| pa_call(app,"pa_communication_read",json!({"communicationId":id}));
    let until=Instant::now()+DEADLINE;
    loop {
        let received=read(&target,&id);
        if received["receipt"]["state"] == "delivered" {
            assert_eq!(received["text"],"admitted on the destination");
            break;
        }
        assert!(Instant::now()<until,"destination did not admit: {received}");
        std::thread::sleep(Duration::from_millis(200));
    }
    let accept=pa_call(&target,"pa_communication_respond",json!({
        "actionId":"cross-accept","communicationId":id,"expectedRevision":2,"response":"accept",
    }));
    assert_eq!(accept["state"],"accepted","{accept}");
    let report=pa_call(&target,"pa_communication_respond",json!({
        "actionId":"cross-report","communicationId":id,"expectedRevision":3,"response":"report","text":"completed",
    }));
    assert_eq!(report["state"],"reported","{report}");
    let until=Instant::now()+DEADLINE;
    while read(&source,&id)["receipt"]["state"]!="reported" {
        assert!(Instant::now()<until,"source did not reconcile the report");
        std::thread::sleep(Duration::from_millis(200));
    }

    let owner=request(&source.daemon,"GET",&settings,None);
    let grant=owner["items"].as_array().unwrap().iter().find(|line|line["to"]["assistantId"]==b)
        .expect("cross-host default grant");
    target.daemon.stop_management();
    let waiting=input("cross-pa-revoke","must remain out of the recipient inbox");
    let pending=send(&source,waiting.clone());
    assert_eq!(pending["state"],"queued","{pending}");
    request(&source.daemon,"PATCH",&settings,Some(&json!({
        "actionId":"direction-revoke","expectedRevision":owner["revision"],
        "change":{"kind":"revoke","grantId":grant["id"]},
    })));
    assert_eq!(send(&source,waiting)["state"],"blocked");
    target.daemon.start();
    let missing=read(&target,pending["communicationId"].as_str().unwrap());
    assert_ne!(missing["text"],"must remain out of the recipient inbox");
    assert_eq!(send(&source,input("cross-pa-after-revoke","refused"))["code"],"communication_revoked");
    let reverse=send(&target,json!({
        "actionId":"cross-pa-reverse","target":{"instanceId":origin,"assistantId":a},"kind":"note","text":"reverse stays allowed",
    }));
    let id=reverse["communicationId"].as_str().expect("reverse independent direction");
    let until=Instant::now()+DEADLINE;
    while read(&source,id)["text"] != "reverse stays allowed" {
        assert!(Instant::now()<until,"reverse direction lost");
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn pa_communications_cross_host_director_reply_is_quiet_and_revocable() {
    let home = world("pc-home", None);
    let project_host = world("pc-dir", None);
    let home_id = pa_instance(&home);
    let project_host_id = pa_instance(&project_host);
    let assistant = pa_seed(&home,"Private PA",&home_id);
    let project = "pc-project";
    project_member(&project_host, project);
    request(&project_host.daemon,"POST","/v2/agent-management/project-mutations",Some(&json!({
        "schema":"cutex/human-management-project-mutation/v1","action_id":"pc-assign-director",
        "project_id":project,"operation":{"kind":"assign_director","cutex_session_id":project_host.sid(0)},
    })));
    pa_pair(&home,&project_host,&home_id,&project_host_id);

    let rules_path = format!("/v2/personal-assistants/{assistant}/project-rules");
    let view = request(&home.daemon,"GET",&rules_path,None);
    let project_ref = json!({"instanceId":project_host_id,"projectId":project});
    let mut rules = view["rules"].as_array().unwrap().clone();
    rules.push(json!({"id":"pc-director-scope","scope":{"kind":"project","ref":project_ref},
        "effect":"include","role":"confirmForYou"}));
    let mut change = json!({"actionId":"pc-project-rules","expectedRevision":view["revision"],
        "expectedDirectoryRevision":view["directoryRevision"],
        "expectedCatalogRevision":view["catalogRevision"],"rules":rules});
    if view["mode"] == "reviewRequired" {
        let preview = request(&home.daemon,"POST",&format!("{rules_path}/preview"),Some(&json!({"rules":rules})));
        change["migrationDigest"] = preview["migrationDigest"].clone();
    }
    request(&home.daemon,"PUT",&rules_path,Some(&change));

    let settings = format!("/v2/personal-assistants/{assistant}/communications");
    let grant_for = |state:&Value| -> Option<Value> {
        state["items"].as_array()?.iter().find(|row| row["source"]=="autoDirectorReply"
            && row["from"]["sessionId"]==project_host.sid(0)
            && row["from"]["projectId"]==project).cloned()
    };
    assert!(grant_for(&request(&home.daemon,"GET",&settings,None)).is_none());

    let contact = |action:&str, kind:&str, thread:Option<&str>| {
        let mut input = json!({"projectId":project,"sessionId":home.sid(0),"assistantHomeInstanceId":home_id,
            "actionId":action,"kind":kind,"text":"Cross-host Director reply fixture"});
        if let Some(thread) = thread { input["communicationId"] = json!(thread); }
        pa_call(&project_host,"director_contact_assistant",input)
    };
    assert_eq!(contact("pc-before-grant","note",None)["code"],"communication_not_allowed");

    let send_request = |action:&str,outcome:&str| {
        let input = json!({"actionId":action,"projectRef":project_ref,"outcome":outcome,
            "sourceRef":"private PA integration fixture","startDirector":false});
        let until=Instant::now()+DEADLINE;
        loop {
            let result=pa_call(&home,"pa_request_prepare",input.clone());
            if result["code"].is_null() { break; }
            assert!(matches!(result["code"].as_str(),Some("destination_scope_unconfirmed"|"destination_scope_stale"|"assistant_unavailable")),
                "request was refused: {result}");
            assert!(Instant::now()<until,"scope acknowledgement pending: {result}");
            std::thread::sleep(Duration::from_millis(200));
        }
        let until=Instant::now()+DEADLINE;
        loop {
            let requests=pa_call(&project_host,"director_request_list",json!({}));
            let id=requests["remoteItems"].as_array().and_then(|items|items.iter().find(|row|
                row["assistantId"]==assistant && row["outcome"]==outcome)).and_then(|item|item["id"].as_str());
            let state=request(&home.daemon,"GET",&settings,None);
            if let (Some(id),Some(grant))=(id,grant_for(&state).filter(|grant|grant["state"]=="active")) {
                return (id.to_owned(),grant);
            }
            assert!(Instant::now()<until,"request or automatic grant pending: {requests} {state}");
            std::thread::sleep(Duration::from_millis(200));
        }
    };
    let (thread,grant)=send_request("pc-request-one","Please review the checklist");
    assert!(grant["expiresAt"].is_string());
    let before=home.fake(0).turns().len();
    let sent=contact("pc-director-quiet-reply","reply",Some(&thread));
    let id=sent["communicationId"].as_str().unwrap_or_else(||panic!("Director reply receipt: {sent}"));
    assert_eq!(contact("pc-director-quiet-reply","reply",Some(&thread))["communicationId"],id);
    let inbox=pa_call(&home,"pa_communication_inbox",json!({}));
    let items=inbox["items"].as_array().unwrap();
    let replies=items.iter().filter(|row|row["communicationId"]==id).collect::<Vec<_>>();
    assert_eq!(replies.len(),1);
    assert_eq!(replies[0]["inReplyTo"],thread);
    assert_eq!(replies[0]["text"],"Cross-host Director reply fixture");
    assert!(!home.wait(Duration::from_secs(1), |_| home.fake(0).turns().len()>before));
    assert!(!home.fake(0).inbox().iter().any(|entry|
        entry.params.to_string().contains("Cross-host Director reply fixture")));

    // Advance the persisted deadline without changing the clock or the running
    // daemon's settings. Both the active grant check and expiry worker see it.
    let backing = home.daemon.home.config_dir.join("runtime/personal-assistants/assistants-v1.sqlite3");
    let db=rusqlite::Connection::open(backing).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(db.execute("UPDATE pa_communication_grants SET body=json_set(body,'$.expiresAt',?3)
        WHERE assistant=?1 AND grant_id=?2",
        rusqlite::params![assistant,grant["id"].as_str().unwrap(),
        (chrono::Utc::now()-chrono::Duration::minutes(1)).to_rfc3339()]).unwrap(),1);
    drop(db);
    assert_eq!(contact("pc-after-expiry","note",None)["code"],"communication_not_allowed");

    let (_,renewed)=send_request("pc-request-two","Please review the second checklist");
    assert_eq!(renewed["id"],grant["id"]);
    let state=request(&home.daemon,"GET",&settings,None);
    request(&home.daemon,"PATCH",&settings,Some(&json!({
        "actionId":"pc-owner-revoke-director","expectedRevision":state["revision"],
        "change":{"kind":"revoke","grantId":renewed["id"]},
    })));
    assert_eq!(contact("pc-after-revoke","note",None)["code"],"communication_revoked");

    // Separate project-request scope still admits a reviewed owner image.
    let path = home.daemon.home.workspace.join("owner-image.gif");
    let mut bytes = b"GIF89a".to_vec();
    bytes.resize(67_000, 42);
    std::fs::write(&path, &bytes).unwrap();
    let submitted=home.submit(0,"pa-image-owner-input","auto",json!({"input":[
        {"type":"text","text":"Send my image with the reviewed request."},{"type":"localImage","path":path}
    ]})).unwrap();
    let reference=submitted["attachmentRefs"][0]["ref"].as_str().expect("owner image snapshot");
    std::fs::remove_file(path).unwrap();
    let draft=json!({"actionId":"pc-image-request","projectRef":project_ref,"outcome":"Review the image",
        "sourceRef":"pa-image-owner-input","ownerImageRefs":[reference],"startDirector":false});
    let queued=pa_call(&home,"pa_request_prepare",draft.clone());
    assert_eq!(queued["state"],"pendingDelivery","{queued}");
    assert_eq!(pa_call(&home,"pa_request_prepare",draft)["actionId"],queued["actionId"]);
    let until=Instant::now()+DEADLINE;
    let request_id=loop {
        let page=pa_call(&project_host,"director_request_list",json!({}));
        if let Some(id)=page["remoteItems"].as_array().and_then(|rows|rows.iter()
            .find(|row|row["outcome"]=="Review the image")).and_then(|row|row["id"].as_str()) {
            break id.to_owned();
        }
        assert!(Instant::now()<until,"image request missing: {page}");
        std::thread::sleep(Duration::from_millis(150));
    };
    let read=pa_call(&project_host,"director_request_image_read",json!({"requestId":request_id,"imageIndex":0}));
    assert_eq!(read["ownerImages"][0]["size"],bytes.len(),"{read}");
    assert_eq!(read["ownerImages"][0]["origin"]["hostId"],home_id);
    assert_eq!(read["ownerImages"][0]["origin"]["messageId"],"pa-image-owner-input");
    assert_eq!(read["ownerImages"][0]["attachmentRef"],reference);
}

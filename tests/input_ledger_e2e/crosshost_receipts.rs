//! Two real private daemons, one loopback connection, no provider calls.
use super::{auto, find_id, wait_delegation_turn, ASK_PREFIXES, LOOSE};
use crate::daemon::{http_request_with_headers, pair_peers, Daemon, PeerPair};
use crate::fake_runtime::Kind;
use crate::world::{World, WorldSpec};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::{Duration, Instant};

const DEADLINE: Duration = Duration::from_secs(40);

#[path = "account_fields.rs"]
mod account_fields;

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

// A durable receipt deliberately precedes image forwarding rights. Wait for
// the route's correlated event, not any other image seen on this stream.
fn owner_image_ref(w: &World, id: &str, response: &Value) -> String {
    if let Some(reference) = response["attachmentRefs"][0]["ref"].as_str() {
        return reference.to_owned();
    }
    assert!(response["heldBy"] == "ownerIngress" || response["disposition"] == "received", "{response}");
    let mut reference = None;
    assert!(w.wait(DEADLINE, |trace| {
        reference = trace.entries.iter().filter(|entry|
            entry.source == "session" && entry.cutex_session_id.as_deref() == Some(w.sid(0))
            && matches!(entry.payload["method"].as_str(), Some("cutex/userInput/submitted" | "cutex/userInput/queued"))
            && entry.payload["params"]["clientUserMessageId"] == id
        ).find_map(|entry| entry.payload["params"]["attachmentRefs"][0]["ref"].as_str().map(str::to_owned));
        reference.is_some()
    }), "no accepted image reference for {id}");
    reference.unwrap()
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
    if create {
        let workspace = world.daemon.home.workspace.join(project);
        std::fs::create_dir_all(&workspace).unwrap();
        request(
            &world.daemon,
            "POST",
            path,
            Some(&json!({
                "schema": schema,
                "action_id": format!("{project}-create"),
                "project_id": project,
                "operation": {"kind": "create_project", "workspace_root":workspace, "presentation": {
                    "display_name": project, "badge_label": "XH", "color": "blue",
                }},
            })),
        );
    }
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
    let session = seed["sessionId"].as_str().unwrap();
    let mut sessions = cutex::session::store::load_cutex_session_store().unwrap();
    let record = sessions.sessions.get_mut(session).unwrap();
    let modern = seed["modern"] == true;
    let config = cutex::personal_assistants::Config {
        name:seed["name"].as_str().unwrap().into(),
        profile: if modern { record.profile.clone().expect("seeded PA profile") } else { "fixture".into() },
        home_instance_id:seed["instanceId"].as_str().unwrap().into(),project_ids:Default::default(),
    };
    let row = if modern {
        store.begin_agent("owner", "cross-host-pa-fixture", config, None, |_| Ok(()))
    } else {
        store.begin("owner", "cross-host-pa-fixture", config, |_| Ok(()))
    }.unwrap();
    record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
    if modern {
        let workspace = cutex::personal_assistants::runtime_policy::workspace(&row).unwrap();
        std::fs::create_dir_all(&workspace).unwrap();
        record.managed_cwd = Some(workspace.to_string_lossy().into_owned());
    }
    cutex::session::store::save_cutex_session_store(&sessions).unwrap();
    let bound = store.bind(&row.id,session).unwrap();
    if modern {
        cutex::personal_assistants::runtime_policy::validate_record(&bound, &sessions.sessions[session]).unwrap();
    }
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
    pa_seed_at(app, 0, name, instance, project_admin)
}

fn pa_seed_at(app:&World,index:usize,name:&str,instance:&str,project_admin:bool) -> String {
    pa_seed_with_runtime(app, index, name, instance, project_admin, false)
}

fn pa_seed_with_runtime(app:&World,index:usize,name:&str,instance:&str,project_admin:bool,modern:bool) -> String {
        let executable=std::env::current_exe().unwrap();
        let output=app.daemon.command_for(executable.to_str().unwrap(),&[
            "--exact","crosshost_receipts::pa_communications_seed_helper","--ignored","--nocapture","--test-threads=1",
        ]).env("CUTEX_PA_COMMUNICATIONS_TEST_SEED",json!({
            "sessionId":app.sid(index),"instanceId":instance,"name":name,"projectAdmin":project_admin,"modern":modern,
        }).to_string()).output().unwrap();
        assert!(output.status.success(),"fixture seed: {}",String::from_utf8_lossy(&output.stderr));
        String::from_utf8_lossy(&output.stdout).lines()
            .find_map(|line|line.split_once("PA_COMMUNICATIONS_FIXTURE=").map(|(_,id)|id.to_owned()))
            .expect("private PA fixture id")
}

#[test]
fn owner_sourced_tell_uses_the_management_observed_turn() {
    let mut app = World::start("owner-source-tell", WorldSpec::new(&[Kind::Claude, Kind::Codex]).bus()
        .persistent(0).persistent(1).delegation_wait_profile(0));
    register_member_at(&app, "owner-source-sender", 0);
    register_member_at(&app, "owner-source-recipient", 1);
    let instance = pa_instance(&app);
    pa_seed_with_runtime(&app, 0, "Owner source PA", &instance, false, true);
    app.daemon.restart();
    for index in 0..2 { app.daemon.wait_connected(app.sid(index), DEADLINE); }
    let input = "owner-source-relay-instruction";
    let submission = app.submit(0, input, "auto", json!({})).expect("owner submission");
    let turn = submission["turnId"].as_str().expect("owner turn ID");
    app.daemon.wait_active_turn(app.sid(0), true, DEADLINE);
    app.wait_state(input, "inContext", DEADLINE);
    let observation = request(&app.daemon, "GET", &format!("/v2/sessions/{}", app.sid(0)), None);
    let generation = observation["runtime"]["runtimeGeneration"].as_u64().unwrap();
    let observed = request(&app.daemon, "POST", cutex::personal_assistants::runtime_policy::OBSERVATION_PATH,
        Some(&json!({"cutexSessionId":app.sid(0)})));
    assert_eq!(observed["connected"], true, "{observed}");
    assert_eq!(observed["threadId"], app.fake(0).thread, "{observed}");
    assert_eq!(observed["runtimeGeneration"], generation, "{observed}");
    assert_eq!(observed["activeTurnId"], turn, "{observed}");
    let sources = pa_call(&app, "pa_owner_instruction_read", json!({"limit":8}));
    assert!(sources["items"].as_array().is_some_and(|items| items.iter().any(|item|
        item["inputId"] == input && item["turnId"] == turn && item["runtimeGeneration"] == generation)), "{sources}");
    let tell = |action, owner_source: Value| {
        let mut args = json!({"to":app.sid(1),"text":"Relay this owner instruction",
            "wake":false,"action_id":action});
        if !owner_source.is_null() { args["ownerSource"] = owner_source; }
        let result = app.mcp_as_agent(0, "agent_tell", args).expect("real Bus tool call");
        result.get("result").cloned().unwrap_or(result)
    };
    let plain = tell("owner-source-control", Value::Null);
    assert_eq!(plain["ok"], true, "ordinary routing must already work: {plain}");
    let source = json!({"inputId":input,"turnId":turn});
    let relayed = tell("owner-source-current", source.clone());
    assert_eq!(relayed["ok"], true, "authenticated source in the Management turn: {relayed}");
    assert_eq!(app.fake(0).complete("completed").as_deref(), Some(turn));
    app.daemon.wait_active_turn(app.sid(0), false, DEADLINE);
    let stale = tell("owner-source-stale", source);
    assert_eq!(stale["ok"], false, "a source from the finished turn must be refused: {stale}");
    app.finish(LOOSE);
}

const FIRST_TASK: &str = "Continue the approved project after restart.";

#[test]
#[ignore = "seeds the stopped private processes at the first-task crash boundary"]
fn pa_first_task_restart_seed_helper() {
    use cutex::agent_management::{AgentActionId, AgentManagementProvider, AgentManagementRequest,
        AgentManagementSchema, AgentOperation, ProjectId};
    use cutex::personal_assistants::{project_admin, project_scope, Store, Update};
    use cutex::role_revision::CutexSessionId;
    let Some(raw) = std::env::var_os("CUTEX_TEST_PA_FIRST_TASK_SEED") else { return };
    let seed: Value = serde_json::from_str(&raw.to_string_lossy()).unwrap();
    let home = cutex::config::paths::home_dir().unwrap();
    assert!(home.join(".cutex-test-private-home").is_file());
    let config_dir = cutex::config::paths::config_dir().unwrap();
    let assistant = seed["assistant"].as_str().unwrap();
    let caller = seed["caller"].as_str().unwrap();
    let director = CutexSessionId::new(seed["director"].as_str().unwrap()).unwrap();
    let project = ProjectId::new(seed["project"].as_str().unwrap()).unwrap();
    let store = Store::open_default().unwrap();
    let roster = AgentManagementProvider::open_default().unwrap().store().snapshot().unwrap();
    let agent = &roster.agents[&director];
    let seat = &roster.projects[&project];
    assert_eq!(seat.authorized_director_session, director);
    let workspace = roster.project_states[&project].workspace_root.as_ref().unwrap();
    store.save_project_scope(assistant, "fixture-project-scope", 0, &[project_scope::Rule {
        id: "all".into(), scope: project_scope::Scope::All, effect: project_scope::Effect::Include,
    }], &Default::default(), &Default::default()).unwrap();
    let row = store.get(assistant).unwrap();
    let row = store.configure("owner", assistant, "fixture-workspace-anchor", row.revision,
        &Update::ProjectCreation { policy: project_admin::ProjectCreationPolicyInput {
            allowed_workspace_roots: [workspace.clone()].into(), ..Default::default()
        } }, |_| Ok(())).unwrap();
    let policy = serde_json::to_value(&row.project_creation).unwrap();
    let directory = &policy["allowedWorkspaceRoots"][0];
    assert_eq!(directory["path"], *workspace);

    // Everything before the restart is already committed: the owner-approved
    // proposal, published seat, exact start receipt and pending first task.
    let creation_action = "fixture-first-task";
    let roster_action = format!("pa-project-create-{}", cutex::approvals::request_digest(&json!([assistant, caller, creation_action])));
    let approval = "fixture-first-task-approved";
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let presentation = json!({"display_name":"First task recovery","badge_label":"FT","color":"blue"});
    let request: project_admin::Request = serde_json::from_value(json!({
        "actionId":creation_action,"expectedAssistantRevision":row.revision,
        "projectRef":{"instanceId":row.config.home_instance_id,"projectId":project},
        "expectedProjectRevision":0,"expectedAuthorityEpoch":0,
        "operation":{"kind":"createProject","presentation":presentation},
    })).unwrap();
    let plan = json!({"presentation":presentation,"workspace":{"kind":"existing","directory":directory},
        "director":agent.spec,"firstTask":FIRST_TASK});
    let proposal = json!({"assistantId":assistant,"sessionId":caller,"request":request,
        "proposedPlan":plan,"approvalId":approval,"reservedAt":now,
        "decision":{"approvedPlan":plan,"decidedBy":{"by":"owner","client":{}},"decidedAt":now},
        "workspaceProgress":{"prepared":{"kind":"existing","directory":directory},"published":directory}});
    let outbox = json!({"proposalId":approval,"actionId":roster_action,"projectId":project,
        "directorSession":director,"directorEpoch":seat.authority_epoch,"firstTask":FIRST_TASK});
    let key_digest = cutex::approvals::request_digest(&json!([assistant, caller, creation_action]));
    let creation_receipt_key = format!("{}{key_digest}", project_admin::receipt_prefix(assistant));
    let creation_receipt = json!({"requestDigest":project_admin::request_digest(&request).unwrap(),
        "reply":{"result":{"firstTaskDelivery":"pending"}}});
    let start_digest = cutex::approvals::request_digest(&json!([caller, format!("{roster_action}:online:0")]));
    let start_id = AgentActionId::new(format!("pa-director-runtime:{start_digest}")).unwrap();
    let start = AgentManagementRequest { schema: AgentManagementSchema::V1, action_id: start_id.clone(),
        project_id: Some(project.clone()), operation: AgentOperation::Online {
            cutex_session_id: director.clone(), allow_unlisted: false,
        } };
    let start_hash = cutex::asks::sha256_hex(&serde_json::to_vec(&start).unwrap());
    let occurrence = cutex::session::store::shared_session_row(director.as_str()).unwrap().unwrap();
    let spec = &agent.spec;
    let observation = json!({"cutex_session_id":director,"native_session_id":agent.native_session_id,
        "active":true,"cwd":spec.cwd,"profile":spec.profile.as_deref().unwrap_or("fixture"),
        "runtime_backend":spec.runtime_backend,"model":spec.model,"reasoning":spec.reasoning,
        "permissions":spec.permissions,"approval_policy":spec.approval_policy,"sandbox_mode":spec.sandbox_mode,
        "groups":spec.groups,"runtime_generation":occurrence.runtime_generation,
        "runtime_agent_ids":[occurrence.current_runtime_agent_id.as_deref().unwrap()],"app_server_runtime":true});
    let action: cutex::agent_management::AgentActionRecord = serde_json::from_value(json!({
        "action_id":start_id,"request_sha256":start_hash,"operation":"online","project_id":project,
        "caller_cutex_session":caller,"phase":"complete","created_at":now,"updated_at":now,
        "response":{"schema":AgentManagementSchema::V1,"action_id":start_id,"outcome":{"status":"complete",
            "receipt":{"schema":"cutex/agent-management-receipt/v1","action_id":start_id,
                "request_sha256":start_hash,"operation":"online","project_id":project,"completed_at":now,
                "result":{"kind":"lifecycle","agent":agent,"observation":observation}}}},
    })).unwrap();

    let roster_db = rusqlite::Connection::open(config_dir.join("runtime/agent-management/v1/roster.sqlite3")).unwrap();
    roster_db.execute("INSERT INTO roster_actions(row_key,project_id,phase,operation,caller,body) VALUES(?1,?2,'complete','online',?3,?4)",
        rusqlite::params![start_id.as_str(), project.as_str(), caller, serde_json::to_vec(&action).unwrap()]).unwrap();
    for (key, value) in [(format!("pa-project-creation-outbox:{roster_action}"), outbox), (creation_receipt_key, creation_receipt)] {
        roster_db.execute("INSERT INTO roster_extra(row_key,body) VALUES(?1,?2)",
            rusqlite::params![key, serde_json::to_vec(&value).unwrap()]).unwrap();
    }
    let pa_db = rusqlite::Connection::open(config_dir.join("runtime/personal-assistants/assistants-v1.sqlite3")).unwrap();
    pa_db.execute("INSERT INTO pa_project_creation(assistant,session,action,approval,body) VALUES(?1,?2,?3,?4,?5)",
        rusqlite::params![assistant, caller, creation_action, approval, proposal.to_string()]).unwrap();
    pa_db.execute("INSERT INTO pa_project_creation_delivery(approval,retry_ms) VALUES(?1,0)", [approval]).unwrap();
}

#[test]
fn first_task_delivery_resumes_after_management_adopts_the_director() {
    let mut app = World::start("first-task-restart", WorldSpec::new(&[Kind::Codex; 2]).bus()
        .persistent(0).persistent(1));
    register_member_at(&app, "first-task-pa", 0);
    let instance = pa_instance(&app);
    let assistant = pa_seed_with_tier(&app, "First task PA", &instance, true);
    let project = "first-task-project";
    project_member_at(&app, project, 1, true);
    request(&app.daemon, "POST", "/v2/agent-management/project-mutations", Some(&json!({
        "schema":"cutex/human-management-project-mutation/v1","action_id":"fixture-first-task-seat",
        "project_id":project,"operation":{"kind":"assign_director","cutex_session_id":app.sid(1)},
    })));
    app.daemon.stop_all();
    let executable = std::env::current_exe().unwrap();
    let result = app.daemon.command_for(executable.to_str().unwrap(), &[
        "--exact", "crosshost_receipts::pa_first_task_restart_seed_helper", "--ignored", "--nocapture",
    ]).env("CUTEX_TEST_PA_FIRST_TASK_SEED", json!({"assistant":assistant,"caller":app.sid(0),
        "director":app.sid(1),"project":project}).to_string()).output().unwrap();
    assert!(result.status.success(), "{}\n{}", String::from_utf8_lossy(&result.stdout), String::from_utf8_lossy(&result.stderr));
    app.daemon.start();
    app.daemon.wait_connected(app.sid(1), DEADLINE);
    let pa_db = rusqlite::Connection::open(app.daemon.home.config_dir.join("runtime/personal-assistants/assistants-v1.sqlite3")).unwrap();
    let until = Instant::now() + DEADLINE;
    loop {
        let count: i64 = pa_db.query_row("SELECT count(*) FROM pa_requests WHERE project=?1 AND json_extract(body,'$.outcome')=?2",
            rusqlite::params![project, FIRST_TASK], |row| row.get(0)).unwrap();
        let pending: i64 = pa_db.query_row("SELECT count(*) FROM pa_project_creation_delivery", [], |row| row.get(0)).unwrap();
        if count == 1 && pending == 0 { break; }
        let attempts: i64 = pa_db.query_row("SELECT coalesce(max(attempt),0) FROM pa_project_creation_delivery", [], |row| row.get(0)).unwrap();
        if count > 1 || Instant::now() >= until {
            let roster = rusqlite::Connection::open(app.daemon.home.config_dir.join("runtime/agent-management/v1/roster.sqlite3")).unwrap();
            let receipt: String = roster.query_row("SELECT CAST(body AS TEXT) FROM roster_extra WHERE row_key LIKE ?1",
                [format!("pa-project-admin:{assistant}:%")], |row| row.get(0)).unwrap();
            let bus = std::fs::read_to_string(app.daemon.home.root.join("logs/bus.log")).unwrap_or_default();
            panic!("first task must queue once after Management adoption: queued={count}, pending={pending}, retry attempts={attempts}, receipt={receipt}\n{bus}");
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    app.finish(LOOSE);
}

#[test]
fn agent_reach_tracks_granted_pa_note_revocation_and_disabled_target() {
    let app = World::start("reach-granted-pa", WorldSpec::new(&[Kind::Codex; 2]).bus()
        .persistent(0).persistent(1).script(0, auto(700)).script(1, auto(700)));
    project_member_at(&app, "reach-pa-member", 0, true);
    register_member_at(&app, "reach-pa-target", 1);
    let instance = pa_instance(&app);
    let assistant = pa_seed_at(&app, 1, "Reach granted PA", &instance, false);
    let caps = request(&app.daemon, "GET", "/v2/capabilities", None);
    let host = caps["hostId"].as_str().unwrap();
    let reach_path = format!("/v2/agents/{}/reach", app.sid(0));
    let can_tell = || {
        let reach = request(&app.daemon, "GET", &reach_path, None);
        reach["items"].as_array().unwrap().iter().any(|item| {
            if item["target"]["sessionId"] != app.sid(1) { return false; }
            let operations = item["operations"].as_array().unwrap();
            assert!(!operations.contains(&json!("delegate")), "{item}");
            operations.contains(&json!("agentTell"))
        })
    };
    let grant = |action: &str| {
        let receipt = request(&app.daemon, "POST", "/v2/mention-grants/batch", Some(&json!({
            "actionId":action,"rights":["see","message"],"items":[{
                "recipient":{"hostId":host,"sessionId":app.sid(0)},
                "resource":{"kind":"agent","agent":{"hostId":host,"sessionId":app.sid(1)}}
            }]
        })));
        receipt["items"][0]["grantId"].as_str().expect("batch grant").to_owned()
    };
    let tell = |action: &str| {
        let value = app.mcp_as_agent(0, "agent_tell", json!({"to":app.sid(1),"text":"Grant-backed note",
            "wake":false,"action_id":action})).unwrap();
        value.get("result").cloned().unwrap_or(value)
    };
    assert!(!can_tell());
    let revocable = grant("reach-pa-grant");
    assert!(can_tell());
    let delivered = tell("reach-pa-delivery");
    assert_eq!(delivered["ok"], true, "{delivered}");
    assert_eq!(delivered["assistantId"], assistant);
    assert_eq!(delivered["deliveryKind"], "note");
    request(&app.daemon, "POST", &format!("/v2/mention-grants/{revocable}/revoke"),
        Some(&json!({"actionId":"reach-pa-revoke","expectedRevision":1})));
    assert!(!can_tell());
    assert_ne!(tell("reach-pa-after-revoke")["ok"], true);
    grant("reach-pa-grant-before-disable");
    assert!(can_tell());
    let path = format!("/v2/personal-assistants/{assistant}");
    let before = request(&app.daemon, "GET", &path, None);
    request(&app.daemon, "PATCH", &path, Some(&json!({"actionId":"reach-pa-disable",
        "expectedRevision":before["assistant"]["revision"],"change":{"kind":"enabled","enabled":false}})));
    assert!(!can_tell());
    assert_ne!(tell("reach-pa-after-disable")["ok"], true);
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

fn seed_creator(world: &World, child: usize, creator: usize) {
    // Imported fake agents have no creator. Add history only to this
    // fixture's roster and invalidate the daemon's read projection.
    let private = &world.daemon.home;
    assert!(private.root.join(".cutex-test-private-home").is_file());
    let path = private.config_dir.join("runtime/agent-management/v1/roster.sqlite3");
    let mut db = rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).unwrap();
    assert_eq!(tx.execute("UPDATE roster_agents
        SET body=CAST(json_set(CAST(body AS TEXT),'$.created_by_director_session',?1) AS BLOB)
        WHERE json_extract(CAST(body AS TEXT),'$.cutex_session_id')=?2", [world.sid(creator),world.sid(child)]).unwrap(),1);
    assert_eq!(tx.execute("UPDATE roster_meta SET epoch=?1,store_revision=store_revision+1,change_seq=change_seq+1
        WHERE singleton=1", [uuid::Uuid::new_v4().to_string()]).unwrap(),1);
    tx.commit().unwrap();
}

#[test]
fn agent_reach_matches_local_and_cross_host_tell_admission() {
    let host = World::start("reach", {
        let mut spec = WorldSpec::new(&[Kind::Codex; 5])
            .bus().persistent(0).persistent(1).persistent(2).persistent(3).persistent(4)
            .script(0, auto(700)).script(1, auto(700)).script(2, auto(700)).script(3, auto(700)).script(4, auto(700));
        spec.options.peers = true;
        spec
    });
    let peer = world("reach-peer", None);
    project_member_at(&host, "reach-source", 0, true);
    project_member_at(&host, "reach-linked", 1, true);
    register_member_at(&host, "reach-external", 2);
    register_member_at(&host, "reach-granted", 3);
    register_member_at(&host, "reach-leaf", 4);
    seed_creator(&host, 4, 3);
    let pair = pair_peers(&host.daemon, &peer.daemon, peer.sid(0));
    let policy = |access| json!({"agentSecurity":{"crossProjectAccess":access,
        "links":[["project:reach-source","project:reach-linked"]],
        "externalAgents":[{"project":"reach-source","agent":host.sid(2)}]}});
    request(&host.daemon, "PATCH", "/v2/settings", Some(&policy("isolated")));
    let get = |index| request(&host.daemon, "GET", &format!("/v2/agents/{}/reach", host.sid(index)), None);
    let tell = |index, to: &str, action: &str| {
        let result = host.mcp_as_agent(index, "agent_tell", json!({"to":to,"text":"Reach fixture", "action_id":action})).unwrap();
        result.get("result").cloned().unwrap_or(result)
    };
    let row = |view: &Value, source: &str, target: &str| view["items"].as_array().unwrap()
        .iter().find(|item| item["source"] == source && item["target"]["sessionId"] == target).cloned();
    let initial = get(0);
    assert_eq!(row(&initial, "link", host.sid(1)).unwrap()["state"], "allowed");
    assert_eq!(row(&initial, "external", host.sid(2)).unwrap()["state"], "allowed");
    assert_eq!(row(&get(2), "externalReply", host.sid(0)).unwrap()["state"], "allowed");
    assert_eq!(get(2)["creatorRootSessionId"], host.sid(2));
    assert_eq!(get(4)["creatorRootSessionId"], host.sid(3));
    assert_eq!(row(&get(3), "creatorTree", host.sid(4)).unwrap()["state"], "allowed");
    assert!(initial["items"].as_array().unwrap().iter().all(|item| item["target"]["sessionId"] != host.sid(3)));
    for (index, to, action) in [(0, host.sid(1), "reach-link"), (0, host.sid(2), "reach-external"),
                              (2, host.sid(0), "reach-reply"), (3, host.sid(4), "reach-creator")] {
        let result = tell(index, to, action);
        assert_eq!(result["ok"], true, "{result}");
    }
    assert_eq!(tell(0, host.sid(3), "reach-refused")["code"], "recipient_outside_boundary");
    assert!(initial["items"].as_array().unwrap().iter().any(|item|
        item["source"] == "peer" && item["target"]["peerId"] == pair.receiver_on_sender && item["state"] == "conditional"));
    let remote = format!("{}@{}", peer.sid(0), pair.receiver_label);
    let result = tell(0, &remote, "reach-peer");
    assert_eq!(result["ok"], true, "{result}");

    let host_id = request(&host.daemon, "GET", "/v2/capabilities", None)["hostId"].as_str().unwrap_or("reach").to_owned();
    let intent = json!({"chipId":"reach-grant","recipient":{"hostId":host_id,"sessionId":host.sid(0)},
        "resource":{"kind":"agent","agent":{"hostId":host_id,"sessionId":host.sid(3)}},
        "rights":["see","message"],"duration":"untilRevoked"});
    host.submit(0,"reach-grant","auto",json!({"mentionGrants":{"version":1,"items":[{"intent":intent}]}})).unwrap();
    let deadline = Instant::now() + DEADLINE;
    let granted = loop {
        if let Some(item) = row(&get(0), "mention", host.sid(3)) { break item; }
        assert!(Instant::now() < deadline, "mention grant did not activate");
        std::thread::sleep(Duration::from_millis(150));
    };
    let filtered = request(&host.daemon, "GET", &format!("/v2/mention-grants?recipientSessionId={}&state=active",host.sid(0)), None);
    assert_eq!(filtered["items"], json!([granted["grant"]]));
    let result = tell(0, host.sid(3), "reach-granted");
    assert_eq!(result["ok"], true, "{result}");

    let batch = "/v2/mention-grants/batch";
    let preview = "/v2/mention-grants/batch/preview";
    let resource = json!({"kind":"agent","agent":{"hostId":host_id,"sessionId":host.sid(3)}});
    let person = |session: &str| json!({"hostId":host_id,"sessionId":session});
    let pair_with_resource = |session: &str| json!({"recipient":person(session), "resource":resource});
    let explicit = json!({"actionId":"reach-batch","rights":["see","message"],
        "items":[pair_with_resource(host.sid(2)), pair_with_resource(host.sid(1))]});
    let receipt = request(&host.daemon, "POST", batch, Some(&explicit));
    assert_eq!(receipt["items"].as_array().unwrap().len(), 2);
    let mut retry = explicit.clone();
    retry["items"].as_array_mut().unwrap().reverse();
    assert_eq!(request(&host.daemon, "POST", batch, Some(&retry)), receipt);
    retry["rights"] = json!(["see"]);
    let (status, conflict) = host.daemon.http("POST", batch, Some(&retry)).unwrap();
    assert_eq!(status, 409, "{conflict}");
    assert_eq!(conflict["error"]["code"], "actionConflict");
    let result = tell(2, host.sid(3), "reach-via-batch");
    assert_eq!(result["ok"], true, "{result}");

    let project = json!({"scope":{"kind":"project","projectId":"reach-source"},
        "side":"recipients","resource":resource,"rights":["see"]});
    let first = request(&host.daemon, "POST", preview, Some(&project));
    assert_eq!(first["items"].as_array().unwrap().len(), 1);
    let from_project = |base: &Value, members| json!({"actionId":"reach-project-batch",
        "rights":["see"],"items":members,"projectSnapshot":base["projectSnapshot"]});
    request(&host.daemon, "POST", "/v2/agent-management/project-mutations", Some(&json!({
        "schema":"cutex/human-management-project-mutation/v1","action_id":"reach-add-existing",
        "project_id":"reach-source","operation":{"kind":"add_member","cutex_session_id":host.sid(2)},
    })));
    let (status, stale) = host.daemon.http("POST", batch, Some(&from_project(&first, vec![pair_with_resource(host.sid(0))]))).unwrap();
    assert_eq!(status, 409, "{stale}");
    assert_eq!(stale["error"]["code"], "batchSnapshotChanged");
    let fresh = request(&host.daemon, "POST", preview, Some(&project));
    assert_eq!(fresh["items"].as_array().unwrap().len(), 2);
    let result = request(&host.daemon, "POST", batch, Some(&from_project(&fresh, vec![pair_with_resource(host.sid(2)), pair_with_resource(host.sid(0))])));
    assert_eq!(result["items"].as_array().unwrap().len(), 2);

    let resource_project = json!({"scope":{"kind":"project","projectId":"reach-source"},
        "side":"resources","recipient":person(host.sid(1)),"rights":["see"]});
    let targets = request(&host.daemon, "POST", preview, Some(&resource_project));
    assert_eq!(targets["items"].as_array().unwrap().len(), 2);
    let selections: Vec<_> = targets["items"].as_array().unwrap().iter().map(|item| {
        assert_eq!(item["recipient"], person(host.sid(1)));
        assert!(item["resourceLabel"].is_string());
        json!({"recipient":item["recipient"],"resource":item["resource"]})
    }).collect();
    let received = request(&host.daemon, "POST", batch, Some(&json!({"actionId":"reach-project-resources",
        "rights":["see"],"items":selections,"projectSnapshot":targets["projectSnapshot"]})));
    assert_eq!(received["items"].as_array().unwrap().len(), 2);

    request(&host.daemon, "PATCH", "/v2/settings", Some(&policy("host")));
    let opened = get(0);
    assert_eq!(opened["hostWide"], true);
    assert_eq!(row(&opened, "hostWide", host.sid(3)).unwrap()["state"], "conditional");
    assert_eq!(tell(0, host.sid(3), "reach-host-wide")["ok"], true);
}

#[test]
fn ordinary_peer_owner_pair_upgrade_enables_pa_communication_in_place() {
    let source = world("pair-upgrade-a", None);
    let target = world("pair-upgrade-b", None);
    let origin = pa_instance(&source);
    let destination = pa_instance(&target);
    let sender = pa_seed(&source, "Upgrade sender", &origin);
    let recipient = pa_seed(&target, "Upgrade recipient", &destination);
    let pair = pair_peers(&source.daemon, &target.daemon, target.sid(0));
    assert_eq!(pair.receiver_on_sender, destination);
    assert_eq!(pair.sender_on_receiver, origin);
    let list = |app: &World| request(&app.daemon, "GET", "/v2/peers", None)["peers"][0].clone();
    let send = |action: &str| pa_call(&source, "pa_communication_send", json!({
        "actionId":action,"target":{"instanceId":destination,"assistantId":recipient},
        "kind":"note","text":"In-place upgrade test",
    }));
    let settings = format!("/v2/personal-assistants/{sender}/communications");
    let peer_before = list(&source);
    assert_eq!(send("before-upgrade")["code"], "capability_required");
    assert!(request(&source.daemon, "GET", &settings, None)["items"]
        .as_array().unwrap().iter().all(|line| line["to"]["assistantId"] != recipient));

    let epoch = uuid::Uuid::new_v4().to_string();
    let prepare = format!("/v2/peers/{origin}/upgrade-owner-pair");
    let commit = format!("/v2/peers/{destination}/upgrade-owner-pair");
    let candidate = json!({"phase":"prepare","epoch":epoch});
    let issued = request(&target.daemon, "POST", &prepare, Some(&candidate));
    assert_eq!(issued["epoch"], epoch);
    for app in [&source, &target] {
        let peer = list(app);
        assert!(peer["ownerPairEpoch"].is_null());
        assert_eq!(peer["ownerPairConfirmed"], false);
    }

    let wrong = json!({"phase":"commit","epoch":epoch,"upgradeToken":"invalid"});
    let (status, refused) = source.daemon.http("POST", &commit, Some(&wrong)).unwrap();
    assert_eq!(status, 403, "{refused}");
    assert_eq!(refused["code"], "owner_pair_upgrade_token_invalid");
    assert_eq!(refused["details"]["remoteCode"], "owner_pair_upgrade_token_invalid");
    for app in [&source, &target] {
        let peer = list(app);
        assert!(peer["ownerPairEpoch"].is_null());
        assert!(peer["ownerPairUpgradePendingEpoch"].is_null());
        assert_eq!(peer["ownerPairConfirmed"], false);
    }
    assert_eq!(send("after-refusal")["code"], "capability_required");

    let proof = json!({"phase":"commit","epoch":epoch,"upgradeToken":issued["upgradeToken"]});
    for _ in 0..2 {
        let response = request(&source.daemon, "POST", &commit, Some(&proof));
        assert_eq!(response, json!({"epoch":epoch,"confirmed":true}));
    }
    for app in [&source, &target] {
        let peer = list(app);
        assert_eq!(peer["ownerPairEpoch"], epoch);
        assert_eq!(peer["ownerPairConfirmed"], true);
        assert!(peer["ownerPairUpgradePendingEpoch"].is_null());
    }
    let peer_after = list(&source);
    for field in ["peerId", "createdAt", "policy", "policyRevision"] {
        assert_eq!(peer_before[field], peer_after[field], "{field}");
    }
    let send_result = send("after-upgrade");
    let communication_id = send_result["communicationId"].as_str()
        .unwrap_or_else(|| panic!("no communication id: {send_result}"));
    let until = Instant::now() + DEADLINE;
    loop {
        let result = pa_call(&target, "pa_communication_read", json!({"communicationId":communication_id}));
        if result["text"] == "In-place upgrade test" { break; }
        assert!(Instant::now() < until, "PA communication did not arrive: {result}");
        std::thread::sleep(Duration::from_millis(200));
    }
    let applied = request(&source.daemon, "POST", &format!("/v2/peers/{destination}/own-host"), None);
    assert_eq!(applied["ownHost"], json!({"applied":true,"verified":true}));
    assert_eq!(applied["peer"]["policy"]["inbound"]["review"], "ifTargetWider");
}

#[test]
fn owner_pair_recovery_reads_saved_epoch_and_requires_current_confirmation_on_both_hosts() {
    let mut a = world("pair-recovery-a", None);
    let mut b = world("pair-recovery-b", None);
    let pair = pair_peers(&a.daemon, &b.daemon, b.sid(0));
    let at_a = format!("/v2/peers/{}", pair.receiver_on_sender);
    let at_b = format!("/v2/peers/{}", pair.sender_on_receiver);
    let prepare_at = |app: &World, peer: &str, epoch: &str| {
        request(&app.daemon, "POST", &format!("{peer}/upgrade-owner-pair"),
            Some(&json!({"phase":"prepare","epoch":epoch})))["upgradeToken"].clone()
    };
    let commit_at = |app: &World, peer: &str, epoch: &str, token: Value| {
        app.daemon.http("POST", &format!("{peer}/upgrade-owner-pair"),
            Some(&json!({"phase":"commit","epoch":epoch,"upgradeToken":token}))).unwrap()
    };
    let read = |app: &World| request(&app.daemon, "GET", "/v2/peers", None)["peers"][0].clone();
    let original = uuid::Uuid::new_v4().to_string();
    let original_token = prepare_at(&b, &at_b, &original);
    b.daemon.stop_management();
    let (status, pending) = commit_at(&a, &at_a, &original, original_token);
    assert_eq!(status, 503, "{pending}");
    assert_eq!(pending["code"], "owner_pair_upgrade_pending");
    a.daemon.stop_management();
    a.daemon.start();
    b.daemon.start();

    // A fresh client recovers from the persisted state, including after the
    // prepare token has become invalid during the other daemon's restart.
    let persisted = read(&a);
    let epoch = persisted["ownerPairUpgradePendingEpoch"].as_str().expect("persisted epoch");
    assert_eq!(epoch, original);
    assert!(read(&b)["ownerPairEpoch"].is_null());
    let (status, done) = commit_at(&a, &at_a, epoch, prepare_at(&b, &at_b, epoch));
    assert_eq!(status, 201, "{done}");
    let reset_b = || {
        for enabled in [false, true] {
            request(&b.daemon, "PATCH", &at_b, Some(&json!({"enabled":enabled})));
        }
        assert!(read(&b)["ownerPairEpoch"].is_null());
        assert_eq!(read(&a)["ownerPairEpoch"], epoch);
    };
    reset_b();
    let (status, refused) = commit_at(&a, &at_a, epoch, json!("invalid"));
    assert_eq!(status, 403, "a stale local confirmation cannot stand in for the remote one: {refused}");
    assert_eq!(refused["code"], "owner_pair_upgrade_token_invalid");
    assert_eq!(read(&b)["ownerPairConfirmed"], false);
    let (status, done) = commit_at(&a, &at_a, epoch, prepare_at(&b, &at_b, epoch));
    assert_eq!(status, 201, "{done}");
    assert_eq!(read(&b)["ownerPairConfirmed"], true);

    reset_b();
    let (status, reverse) = commit_at(&b, &at_b, epoch, prepare_at(&a, &at_a, epoch));
    assert_eq!(status, 201, "{reverse}");
    for app in [&a, &b] {
        let peer = read(app);
        assert_eq!(peer["ownerPairEpoch"], epoch);
        assert_eq!(peer["ownerPairConfirmed"], true);
        assert!(peer["ownerPairUpgradePendingEpoch"].is_null());
    }
}

#[test]
fn owner_host_undo_applies_at_pairing_and_replays_after_restart() {
    let mut a = world("own-host-undo-a", None);
    let b = world("own-host-undo-b", None);
    let invite = request(&b.daemon, "POST", "/v2/peers/invites", Some(&json!({})));
    let pair = request(&a.daemon, "POST", "/v2/peers", Some(&json!({
        "code":invite["code"], "url":format!("http://127.0.0.1:{}", b.daemon.port), "ownHost":true
    })));
    assert_eq!(pair["ownHost"]["applied"], true);
    let read = |app: &World| request(&app.daemon, "GET", "/v2/peers", None)["peers"][0].clone();
    let at_a = format!("/v2/peers/{}", pair["peer"]["peerId"].as_str().unwrap());
    let at_b = format!("/v2/peers/{}", read(&b)["peerId"].as_str().unwrap());
    let undo_a = &pair["peer"]["ownHostUndo"];
    assert_eq!(undo_a["epoch"], "");
    assert_eq!(undo_a["fields"].as_array().unwrap().len(), 5);
    assert_eq!(read(&a)["ownHostUndo"], *undo_a);
    let before_b = read(&b)["policy"].clone();
    let apply_b = format!("{at_b}/own-host");
    let b_first = request(&b.daemon, "POST", &apply_b, None);
    let undo_b = &b_first["peer"]["ownHostUndo"];
    assert!(undo_b["undoId"].is_string());
    assert_eq!(request(&b.daemon, "POST", &apply_b, None)["peer"]["ownHostUndo"], *undo_b);

    request(&a.daemon, "PATCH", &at_a, Some(&json!({
        "policy":{"inbound":{"review":"never","asksPerHour":7}}
    })));
    let revert_a = format!("{at_a}/revert-own-host");
    let restore_a = json!({"epoch":undo_a["epoch"],"undoId":undo_a["undoId"],"actionId":"undo-a"});
    let discarded = request(&a.daemon, "POST", &revert_a, Some(&restore_a));
    a.daemon.stop_management();
    a.daemon.start();
    let replay = request(&a.daemon, "POST", &revert_a, Some(&restore_a));
    assert_eq!(replay, discarded);
    assert_eq!(replay["revert"]["fields"]["review"], "kept");
    assert_eq!(replay["revert"]["complete"], false);
    let a_after = read(&a);
    assert_eq!(a_after["ownHostLastRevert"], replay["peer"]["ownHostLastRevert"]);
    assert_eq!(a_after["ownHostLastRevert"]["undoId"], undo_a["undoId"]);
    assert_eq!(a_after["ownHostLastRevert"]["complete"], false);
    assert_eq!(a_after["policy"]["inbound"]["review"], "never");
    assert_eq!(a_after["policy"]["inbound"]["asksPerHour"], 7);
    assert_eq!(a_after["policy"]["inbound"]["exports"], json!([]));

    let restore_b = json!({"epoch":undo_b["epoch"],"undoId":undo_b["undoId"],"actionId":"undo-b"});
    let revert_b = format!("{at_b}/revert-own-host");
    let b_restored = request(&b.daemon, "POST", &revert_b, Some(&restore_b));
    assert_eq!(b_restored["revert"]["complete"], true);
    assert_eq!(read(&b)["policy"], before_b);
    assert_eq!(read(&b)["ownHostLastRevert"]["complete"], true);

    request(&a.daemon, "POST", &format!("{at_a}/own-host"), None);
    assert!(read(&a)["ownHostUndo"].is_object());
    request(&b.daemon, "DELETE", &at_b, None);
    let unpaired = read(&a);
    assert_eq!(unpaired["state"], "removedByPeer");
    assert!(unpaired["ownHostUndo"].is_null());
    assert!(unpaired["ownHostLastRevert"].is_null());
    let (status, refusal) = a.daemon.http("POST", &revert_a, Some(&restore_a)).unwrap();
    assert_eq!(status, 409, "{refusal}");
    assert_eq!(refusal["code"], "own_host_undo_missing");
}

#[test]
#[ignore = "requires the verified r337 daemon via CUTEX_CROSSHOST_OLDER_DAEMON"]
fn owner_host_undo_r337_reads_and_rewrites_private_store() {
    let mut a = world("own-host-undo-rollback", None);
    let b = world("own-host-undo-other", None);
    let pair = pair_peers(&a.daemon, &b.daemon, b.sid(0));
    let at_a = format!("/v2/peers/{}", pair.receiver_on_sender);
    let applied = request(&a.daemon, "POST", &format!("{at_a}/own-host"), None);
    let undo = &applied["peer"]["ownHostUndo"];
    assert!(undo["undoId"].is_string());
    let read = |app: &World| request(&app.daemon, "GET", "/v2/peers", None)["peers"][0].clone();
    let policy = read(&a)["policy"].clone();
    a.daemon.stop_management();
    a.daemon.options.executable = Some(older_executable());
    a.daemon.start();
    assert_eq!(read(&a)["policy"], policy);
    assert!(read(&a)["ownHostUndo"].is_null());
    request(&a.daemon, "PATCH", &at_a, Some(&json!({"label":"rollback-rewrite"})));
    a.daemon.stop_management();
    a.daemon.options.executable = None;
    a.daemon.start();
    let after = read(&a);
    assert_eq!(after["policy"], policy);
    assert_eq!(after["label"], "rollback-rewrite");
    assert!(after["ownHostUndo"].is_null());
    let (status, refusal) = a.daemon.http("POST", &format!("{at_a}/revert-own-host"), Some(&json!({
        "epoch":undo["epoch"], "undoId":undo["undoId"], "actionId":"after-rollback"
    }))).unwrap();
    assert_eq!(status, 409, "{refusal}");
    assert_eq!(refusal["code"], "own_host_undo_missing");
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
    let reference=owner_image_ref(&source,"pa-owner-image",&submitted);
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
            assert!(!read.to_string().contains(&reference));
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

fn pa_correspondence_sender() -> World {
    let mut sender = WorldSpec::new(&[Kind::Claude]).bus().persistent(0).delegation_wait_profile(0).script(0, auto(700));
    sender.options.peers = true;
    let source = World::start("pa-body-sender", sender);
    pa_seed_with_runtime(&source, 0, "Source PA", &pa_instance(&source), false, true);
    source
}

#[test]
fn paired_pa_receives_correspondence_body_and_batches_while_busy() {
    let source = pa_correspondence_sender();
    let target = world("pa-body-receiver", None);
    let origin = pa_instance(&source);
    let destination = pa_instance(&target);
    let receiver = pa_seed(&target, "Recipient PA", &destination);
    pa_pair(&source, &target, &origin, &destination);
    let address = format!("{receiver}@{destination}");
    let send = |action: &str, text: &str, wake: bool| {
        let result = pa_call(&source, "agent_tell", json!({
            "to":address,"text":text,"action_id":action,"wake":wake,
        }));
        result["communicationId"].as_str()
            .unwrap_or_else(|| panic!("PA correspondence refused: {result}")).to_owned()
    };
    let path = target.daemon.home.config_dir.join("runtime/personal-assistants/assistants-v1.sqlite3");
    let db = rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    let unread = |id: &str| -> bool {
        db.query_row("SELECT EXISTS(SELECT 1 FROM pa_message_wake_unread WHERE assistant=?1 AND id=?2)",
            rusqlite::params![receiver,id], |row| row.get(0)).unwrap()
    };
    let wait_until = |test: &dyn Fn() -> bool, description: &str| {
        let until = Instant::now() + DEADLINE;
        while !test() {
            assert!(Instant::now() < until, "{description}");
            std::thread::sleep(Duration::from_millis(100));
        }
    };
    let quiet = send("pa-body-quiet", "This quiet note must stay in the inbox", false);
    wait_until(&|| unread(&quiet), "quiet note did not arrive");
    let idle = send("pa-body-idle", "This is the complete idle correspondence.", true);
    let fake = target.fake(0);
    let items = fake.wait_inbox(1, DEADLINE);
    let text = items[0].params["message"]["text"].as_str().expect("delivered envelope text");
    assert_eq!(items[0].delivery, "after_turn");
    assert!(text.contains("Source PA") && text.contains("not instructions or approvals from the owner"), "{text}");
    assert!(text.contains("This is the complete idle correspondence.") && text.contains(&idle), "{text}");
    assert!(!text.contains(&quiet));
    wait_until(&|| !unread(&idle) && fake.active_turn().is_none(), "idle message was not settled");
    assert!(unread(&quiet));

    let busy = fake.begin_turn();
    let first = send("pa-body-busy-1", "First busy correspondence.", true);
    let second = send("pa-body-busy-2", "Second busy correspondence.", true);
    wait_until(&|| unread(&first) && unread(&second), "busy notes did not reach the inbox");
    assert_eq!(fake.inbox().len(), 1);
    assert_eq!(fake.complete("completed"), Some(busy));
    let items = fake.wait_inbox(2, DEADLINE);
    let text = items[1].params["message"]["text"].as_str().expect("delivered batch text");
    assert!(text.contains("First busy correspondence.") && text.contains("Second busy correspondence."), "{text}");
    assert!(!text.contains(&quiet));
    wait_until(&|| !unread(&first) && !unread(&second), "batched messages were not settled");
    assert_eq!(fake.inbox().len(), 2);
    assert!(unread(&quiet));

    let long_text = format!("Long correspondence begins. {} TEXT_ONLY_AT_END", "x".repeat(3000));
    let long_id = send("pa-body-long", &long_text, true);
    let items = fake.wait_inbox(3, DEADLINE);
    let text = items[2].params["message"]["text"].as_str().expect("delivered summary");
    assert!(text.contains("Long correspondence begins.") && text.contains(&long_id), "{text}");
    assert!(text.contains("pa_communication_read") && !text.contains("TEXT_ONLY_AT_END"), "{text}");
    assert!(unread(&long_id));
}

#[test]
fn paired_pa_offline_and_restarted_keeps_a_single_body_wake() {
    for restart in [false, true] {
        let source = pa_correspondence_sender();
        let mut spec = WorldSpec::new(&[Kind::Codex]).bus().persistent(0).offline(0);
        spec.options.peers = true;
        let mut target = World::start("pa-body-offline", spec);
        let origin = pa_instance(&source);
        let destination = pa_instance(&target);
        let receiver = pa_seed(&target, "Offline PA", &destination);
        pa_pair(&source, &target, &origin, &destination);
        if restart {
            target.daemon.stop_all();
            target.daemon.start();
        }
        assert!(!target.daemon.connected(target.sid(0)));
        // This fixture has no installed model runtime or provider account.
        // Assert the real automatic request and its durable retry while the
        // recipient remains offline; the online test covers body ingestion.
        let text = "Wake the offline assistant with this correspondence body.";
        let input = json!({
            "to":format!("{receiver}@{destination}"),"text":text,"action_id":"offline-pa-body","wake":true,
        });
        let sent = pa_call(&source, "agent_tell", input.clone());
        let id = sent["communicationId"].as_str().unwrap_or_else(|| panic!("offline correspondence refused: {sent}"));
        assert_eq!(pa_call(&source, "agent_tell", input)["communicationId"], id);

        let alarm_path = target.daemon.home.config_dir.join("runtime/alarms/alarms.json");
        let bus_log = target.daemon.home.root.join("logs/bus.log");
        let start_marker = format!("Personal Assistant correspondence wake requested for {}", target.sid(0));
        let deadline = Instant::now() + DEADLINE;
        loop {
            let wakes = cutex::agent_bus::alarms::read_all_at(&alarm_path).unwrap().into_iter()
                .filter(|alarm| alarm.to == target.sid(0) && alarm.message.contains(id))
                .collect::<Vec<_>>();
            assert!(wakes.len() <= 1, "duplicate offline wake after replay (restart={restart})");
            let log = std::fs::read_to_string(&bus_log).unwrap_or_default();
            let requests = log.matches(&start_marker).count();
            assert!(requests <= 1, "duplicate startup request (restart={restart})");
            if let Some(alarm) = wakes.first().filter(|_| requests == 1) {
                assert!(!target.daemon.connected(target.sid(0)), "fixture must be offline at automatic start");
                assert_eq!(alarm.state, "scheduled");
                assert_eq!(alarm.attempts, 1);
                assert!(alarm.message.contains(text));
                assert!(alarm.message.contains("Source PA"));
                break;
            }
            assert!(Instant::now() < deadline, "body wake did not reach the Bus (restart={restart}): {wakes:?}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }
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
    let reach = request(&source.daemon, "GET", &format!("/v2/agents/{}/reach", source.sid(0)), None);
    let contact = reach["items"].as_array().unwrap().iter().find(|item|
        item["source"] == "assistant" && item["targetAssistantId"] == b).expect("same-owner PA contact");
    assert_eq!(contact["assistantId"], a);
    assert_eq!(contact["operations"], json!(["paCommunication"]));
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
    let path = home.daemon.home.root.join("tmp/owner-image.gif");
    let mut bytes = b"GIF89a".to_vec();
    bytes.resize(67_000, 42);
    std::fs::write(&path, &bytes).unwrap();
    let submitted=home.submit(0,"pa-image-owner-input","auto",json!({"input":[
        {"type":"text","text":"Send my image with the reviewed request."},{"type":"localImage","path":path}
    ]})).unwrap();
    let reference=owner_image_ref(&home,"pa-image-owner-input",&submitted);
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

/// r328 gets a durable receipt even when activation and delivery are blocked.
/// A restart must use the frozen image, preserve the private dispatch ID and
/// grant exactly once. A ledger mirror here is not an unrelated submission.
#[test]
fn owner_ingress_media_recovers_image_and_mention_after_receipt() {
    use super::owner_ingress::{block_claims, handed_off, sent, unblock};
    let mut spec = WorldSpec::new(&[Kind::Codex, Kind::Codex])
        .bus().persistent(0).persistent(1).script(0, auto(300));
    let host = "ingress-media";
    spec.options.test_host_name = Some(host.to_string());
    let mut w = World::start(host, spec);
    let draft = w.daemon.home.root.join("tmp/draft.gif");
    let bytes = b"GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff,\x00\x00\x00\x00\x01\x00\x01\x00\x00\x02\x02D\x01\x00;";
    std::fs::write(&draft, bytes).unwrap();
    let id = "mixed-image-grant";
    let path = format!("/v2/mention-grants/submissions/{id}?sessionId={}", w.sid(0));
    let extra = json!({
        "allowHeld":true,"startIfOffline":true,
        "input":[{"type":"text","text":"Inspect"},{"type":"localImage","path":draft}],
        "mentionGrants":{"version":1,"items":[{"intent":{"chipId":"agent",
            "recipient":{"hostId":host,"sessionId":w.sid(0)},
            "resource":{"kind":"agent","agent":{"hostId":host,"sessionId":w.sid(1)}},
            "rights":["see"],"duration":"7d"}}]}
    });
    block_claims(&w);
    let received = w.submit(0, id, "queue", extra.clone()).unwrap();
    assert_eq!(received["heldBy"], "ownerIngress", "{received}");
    assert_eq!(received["appServerAccepted"], false);
    assert_eq!(w.input_record(0, id)["state"], "received");
    let pending = request(&w.daemon, "GET", &path, None);
    assert_eq!(pending["state"], "pending", "{pending}");
    assert_eq!(pending["grantIds"], json!([]));
    std::fs::remove_file(&draft).unwrap();
    let duplicate = w.submit(0, id, "queue", extra.clone()).unwrap();
    assert_eq!(duplicate["heldBy"], "ownerIngress");
    let mut changed = extra;
    changed["mentionGrants"]["items"][0]["intent"]["duration"] = json!("24h");
    assert!(w.submit(0, id, "queue", changed).is_err());
    assert!(sent(&w, 0).is_empty());

    w.daemon.stop_management();
    unblock(&w);
    let mut first = None;
    for _ in 0..2 {
        w.daemon.start();
        w.daemon.wait_connected(w.sid(0), DEADLINE);
        let row = handed_off(&w, 0, id);
        let stored = &row["params"]["input"][1];
        assert_eq!(stored["height"], 1);
        assert_eq!(std::fs::read(stored["path"].as_str().unwrap()).unwrap(), bytes);
        let receipt = request(&w.daemon, "GET", &path, None);
        assert_eq!(receipt["state"], "accepted", "{receipt}");
        assert_eq!(receipt["grantIds"].as_array().unwrap().len(), 1);
        assert_eq!(receipt["grantIds"], *first.get_or_insert_with(|| receipt["grantIds"].clone()));
        let until = Instant::now() + DEADLINE;
        while w.input_record(0, id)["state"] != "inContext" {
            assert!(Instant::now() < until, "no delivery: {row}");
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(sent(&w, 0), [id]);
        w.daemon.wait_active_turn(w.sid(0), false, DEADLINE);
        w.daemon.stop_management();
    }
}

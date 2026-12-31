//! owner-ingress-v1 and owner-ingress-all-v1. A private Management child, its own databases and a fake
//! native endpoint. Run with --test input_ledger_e2e owner_ingress -- --test-threads=1.
//! Use the HTTP point read for reconciliation, including across process death:
//! replaying an SSE trace alone could miss the interval right after the receipt.

use super::{auto, daemon, has_feature, Kind, Script, World, WorldSpec, T};
use cutex::management::v2::contract_validation::{
    validate_cutex_event_message, validate_cutex_request, validate_cutex_response,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};

const SUBMIT: &str = "cutex/userInput/submit";
const INGRESS: &str = "owner-ingress.sqlite3";
const SOURCE: &str = "owner-input.sqlite3";

#[path = "owner_delivery.rs"]
mod delivery;

fn world(name: &str) -> World {
    World::start(name, WorldSpec::new(&[Kind::Codex]).script(0, auto(300)))
}

// No CREATE: a spelling error must not silently give the test a fresh DB.
fn db(w: &World, file: &str, flags: OpenFlags) -> Connection {
    let path = w
        .daemon
        .home
        .config_dir
        .join("runtime/management-v2")
        .join(file);
    Connection::open_with_flags(path, flags).unwrap()
}

fn inject(w: &World, sql: &str) {
    db(w, INGRESS, OpenFlags::SQLITE_OPEN_READ_WRITE)
        .execute_batch(sql)
        .unwrap();
}

// Stop a claim at its transaction boundary, without holding a lock needed
// for another HTTP request. The persisted head stays in received.
pub(super) fn block_claims(w: &World) {
    inject(
        w,
        "CREATE TRIGGER block_claim BEFORE UPDATE OF state ON owner_ingress
        WHEN NEW.state='dispatching' BEGIN SELECT RAISE(ABORT, 'test: before claim'); END;",
    );
}

pub(super) fn unblock(w: &World) {
    inject(w, "DROP TRIGGER block_claim");
}

fn row(w: &World, index: usize, id: &str) -> Option<Value> {
    db(w, INGRESS, OpenFlags::SQLITE_OPEN_READ_ONLY).query_row(
        "SELECT seq,state,params,body_sha256,management_request_id,outcome FROM owner_ingress
         WHERE session=?1 AND client_user_message_id=?2",
        [w.sid(index), id], |r| Ok(json!({
            "sequence":r.get::<_,i64>(0)?, "state":r.get::<_,String>(1)?,
            "params":serde_json::from_str::<Value>(&r.get::<_,String>(2)?).unwrap(),
            "sha":r.get::<_,String>(3)?, "request":r.get::<_,String>(4)?,
            "outcome":r.get::<_,Option<String>>(5)?.map(|v|serde_json::from_str::<Value>(&v).unwrap()),
        }))
    ).optional().unwrap()
}

#[track_caller]
fn wait_state(state: &str, mut read: impl FnMut() -> Value) -> Value {
    let until = Instant::now() + T;
    loop {
        let record = read();
        if record["state"] == state {
            return record;
        }
        assert!(
            Instant::now() < until,
            "expected {state}, last record {record}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn settled(w: &World, index: usize, id: &str) -> Value {
    wait_state("inContext", || w.input_record(index, id))
}

pub(super) fn handed_off(w: &World, index: usize, id: &str) -> Value {
    wait_state("handedOff", || row(w, index, id).expect("durable receipt"))
}

// Count native calls, including ones whose reply was lost. Looking only at
// the fake's resulting history would hide an accidental second attempt.
pub(super) fn sent(w: &World, index: usize) -> Vec<String> {
    w.fake(index)
        .calls()
        .into_iter()
        .filter(|c| {
            matches!(c.method.as_str(), "turn/start" | "turn/steer")
                || (c.method == "claude/input/submit" && !c.params["messageId"].is_string())
        })
        .map(|c| {
            c.params["clientUserMessageId"]
                .as_str()
                .or_else(|| c.params["clientId"].as_str())
                .unwrap()
                .to_owned()
        })
        .collect()
}

fn params(id: &str) -> Value {
    json!({"clientUserMessageId":id,"origin":{"kind":"other","clientId":"input-ledger-e2e"},
           "strategy":"auto","input":[{"type":"text","text":id,"text_elements":[]}],"ingress":true})
}

fn post(w: &World, body: &Value) -> (u16, Value) {
    w.daemon
        .http(
            "POST",
            &format!("/v2/sessions/{}/cutex/requests", w.sid(0)),
            Some(body),
        )
        .unwrap()
}

fn classic_request(id: &str) -> Value {
    let mut input = params(id);
    input.as_object_mut().unwrap().remove("ingress");
    let request =
        json!({"requestId":uuid::Uuid::new_v4().to_string(),"method":SUBMIT,"params":input});
    validate_cutex_request(&request).unwrap();
    request
}

// A storage refusal before forwarding must release the management request
// as well as the client message ID. Retry the identical wire body on recovery.
fn blocked_classic(w: &World, id: &str) -> Value {
    let request = classic_request(id);
    let (status, body) = post(w, &request);
    assert_eq!(status, 503, "{body}");
    let error = &body["error"];
    assert_eq!(error["code"], "owner_input_backlog_pending", "{body}");
    assert_eq!(error["retryable"], true);
    assert_eq!(error["details"]["reason"], "ownerIngress");
    assert_eq!(error["details"]["retryAfterMs"], 500);
    request
}

fn retry_classic(w: &World, request: &Value) -> Value {
    let (status, body) = post(w, request);
    assert_eq!(status, 200, "{body}");
    validate_cutex_response(&body).unwrap();
    assert_eq!(post(w, request), (status, body.clone()));
    let result = &body["cutex"]["result"];
    no_delivery(result);
    assert_eq!(result["disposition"], "held");
    assert_eq!(result["heldBy"], "ownerIngress");
    for field in ["sequence", "durable", "inputId"] {
        assert!(result.get(field).is_none(), "{body}");
    }
    assert_eq!(
        result["clientUserMessageId"],
        request["params"]["clientUserMessageId"]
    );
    result.clone()
}

fn no_delivery(result: &Value) {
    assert!(
        result.get("input").is_none(),
        "receipt embedded a ledger read: {result}"
    );
    assert_eq!(result["appServerAccepted"], false, "{result}");
    for key in ["nativeRequestId", "turnId", "queue"] {
        assert_eq!(result.get(key), Some(&Value::Null), "{result}");
    }
}

#[test]
fn both_held_reasons_are_valid_in_replies_and_events() {
    for reason in ["hostBusy", "ownerIngress", "unregistered"] {
        let valid = reason != "unregistered";
        let held = json!({"clientUserMessageId":"client-a","heldBy":reason,
            "heldSince":"2026-12-26T10:00:00.000Z","heldUntil":"2026-12-26T10:01:00.000Z"});
        let mut result = held.clone();
        result.as_object_mut().unwrap().extend(
            json!({"disposition":"held","appServerAccepted":false,
            "nativeRequestId":null,"turnId":null,"queue":null})
            .as_object()
            .unwrap()
            .clone(),
        );
        let response = json!({"contractVersion":2,"requestId":"request-a","cutexSessionId":"cutex.a",
            "cutex":{"method":SUBMIT,"result":result}});
        assert_eq!(
            validate_cutex_response(&response).is_ok(),
            valid,
            "{reason}"
        );
        let mut event = params("client-a");
        event.as_object_mut().unwrap().remove("ingress");
        event
            .as_object_mut()
            .unwrap()
            .extend(held.as_object().unwrap().clone());
        event["managementRequestId"] = json!("request-a");
        let wire = json!({"method":"cutex/userInput/held","params":event});
        assert_eq!(
            validate_cutex_event_message(&wire).is_ok(),
            valid,
            "{reason}"
        );
    }
}

#[test]
fn receipts_reconcile_immediately_and_replays_cannot_overtake_or_replace() {
    receipt_order("ingress-wire", "auto");
}

#[test]
fn queued_receipts_keep_strict_native_order_across_client_versions() {
    receipt_order("ingress-queue-wire", "queue");
}

// The middle input is always explicitly queued. Exercise both the mixed
// strategy case and a control where all three owners request the same queue.
fn receipt_order(name: &str, strategy: &str) {
    let w =
        super::admission_fixture::world(name, WorldSpec::new(&[Kind::Codex]).script(0, auto(300)));
    let _readers = super::admission_fixture::ready_readers(&w);
    assert!(has_feature(&w, "owner-ingress-v1"));
    let (status, caps) = w.daemon.http("GET", "/v2/capabilities", None).unwrap();
    assert_eq!(status, 200);
    assert_eq!(caps["features"]["ownerIngressAllV1"], true);
    assert_eq!(
        caps["featureList"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|f| *f == "owner-ingress-all-v1")
            .count(),
        1
    );
    block_claims(&w);
    let mut body = json!({"requestId":"first-request","method":SUBMIT,"params":params("first")});
    body["params"]["strategy"] = json!(strategy);
    validate_cutex_request(&body).unwrap();
    let (status, reply) = post(&w, &body);
    assert_eq!(status, 200, "{reply}");
    validate_cutex_response(&reply).unwrap();
    let first = &reply["cutex"]["result"];
    no_delivery(first);
    assert_eq!(first["disposition"], "received");
    assert_eq!(first["durable"], true);
    assert_eq!(first["inputId"], "first");
    assert_eq!(first["clientUserMessageId"], "first");
    let first_read = w.input_record(0, "first");
    let stored = row(&w, 0, "first").unwrap();
    assert_eq!(stored["state"], "received");
    assert_eq!(stored["request"], "first-request");
    assert_eq!(stored["sequence"], first["sequence"]);
    assert!(first["sequence"].as_i64().unwrap() > 0);
    let input = &body["params"]["input"];
    assert_eq!(&stored["params"]["input"], input);
    assert_eq!(
        stored["sha"],
        format!("{:x}", Sha256::digest(serde_json::to_vec(input).unwrap()))
    );

    assert_eq!(post(&w, &body), (200, reply.clone()));
    body["requestId"] = json!("fresh-request");
    let (status, duplicate) = post(&w, &body);
    assert_eq!(status, 200, "{duplicate}");
    assert_eq!(duplicate["cutex"]["result"], *first);
    assert_eq!(duplicate["cutex"]["result"]["sequence"], first["sequence"]);
    for request in ["fresh-request", "another-request"] {
        body["requestId"] = json!(request);
        body["params"]["input"][0]["text"] = json!("changed");
        let (status, error) = post(&w, &body);
        assert_eq!(status, 409, "{error}");
        assert_eq!(error["error"]["code"], "idempotency_conflict");
    }
    assert_eq!(row(&w, 0, "first").unwrap(), stored);

    let legacy = w
        .submit(0, "second", "queue", json!({"allowHeld":true}))
        .unwrap();
    let legacy_read = w.input_record(0, "second");
    no_delivery(&legacy);
    assert_eq!(legacy["disposition"], "held");
    assert_eq!(legacy["heldBy"], "ownerIngress");
    let time =
        |key: &str| chrono::DateTime::parse_from_rfc3339(legacy[key].as_str().unwrap()).unwrap();
    assert_eq!(
        time("heldUntil") - time("heldSince"),
        chrono::Duration::seconds(60)
    );
    assert!(
        row(&w, 0, "second").unwrap()["sequence"].as_i64().unwrap()
            > first["sequence"].as_i64().unwrap()
    );
    let first_surface = if strategy == "queue" {
        "nextUp"
    } else {
        "timeline"
    };
    for (id, receipt, record, surface) in [
        ("first", first, first_read, first_surface),
        ("second", &legacy, legacy_read, "nextUp"),
    ] {
        // The older desktop also calls input/get when result.input is absent.
        // Demand the first point read, with no retry loop or event wait.
        assert!(receipt.get("input").is_none());
        assert_eq!(record["inputId"], id);
        assert_eq!(record["state"], "received");
        assert_eq!(record["surface"], surface);
        assert!(record["rev"].as_u64().unwrap() > 0);
    }
    let mut classic = classic_request("classic");
    classic["params"]["strategy"] = json!(strategy);
    validate_cutex_request(&classic).unwrap();
    let held = retry_classic(&w, &classic);
    let third = row(&w, 0, "classic").unwrap();
    assert_eq!(third["request"], classic["requestId"]);
    assert_eq!(third["state"], "received");
    assert!(
        third["sequence"].as_i64().unwrap()
            > row(&w, 0, "second").unwrap()["sequence"].as_i64().unwrap()
    );
    assert_eq!(w.input_record(0, "classic")["state"], "received");
    assert!(sent(&w, 0).is_empty());

    unblock(&w);
    for id in ["first", "second"] {
        settled(&w, 0, id);
        handed_off(&w, 0, id);
    }
    let retry = w
        .submit(0, "first", strategy, json!({"ingress":true}))
        .unwrap();
    assert_eq!(retry["sequence"], first["sequence"]);
    assert_eq!(w.input_record(0, "first")["state"], "inContext");
    w.daemon.wait_active_turn(w.sid(0), false, T);
    settled(&w, 0, "classic");
    assert_eq!(handed_off(&w, 0, "classic")["sequence"], third["sequence"]);
    assert_eq!(retry_classic(&w, &classic), held);
    check_receipt_delivery(w, strategy);
}

fn check_receipt_delivery(w: World, strategy: &str) {
    let ids = ["first", "second", "classic"];
    let records = ids.map(|id| settled(&w, 0, id));
    w.daemon.wait_active_turn(w.sid(0), false, T);
    let calls: Vec<_> = w
        .fake(0)
        .calls()
        .into_iter()
        .filter(|c| c.owner_result.is_some())
        .collect();
    let attempts = sent(&w, 0);
    let turns = w.fake(0).turns();
    let trace = w.finish(super::STRICT);
    let events: Vec<_> = trace
        .entries
        .iter()
        .filter(|e| e.source == "session")
        .map(|e| (&e.payload["method"], &e.payload["params"]))
        .collect();
    let routed: Vec<_> = events
        .iter()
        .filter(|(method, _)| *method == "cutex/userInput/routeAccepted")
        .map(|(_, p)| p["clientUserMessageId"].as_str().unwrap())
        .collect();
    assert_eq!(
        routed, ids,
        "dispatch order must match the durable receipt order"
    );

    let mut history = Vec::new();
    for turn in &turns {
        for item in turn["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|i| i["type"] == "userMessage")
        {
            let id = item["clientId"].as_str().unwrap();
            let index = ids.iter().position(|expected| *expected == id).unwrap();
            assert_eq!(records[index]["turnId"], turn["id"], "{id}: {turn}");
            history.push(id);
        }
    }
    if history == ["first", "classic", "second"] {
        // Only a queued next-turn request can be passed by a live steer.
        assert_eq!(strategy, "auto");
        let queued = events
            .iter()
            .position(|(method, p)| {
                *method == "cutex/userInput/queued"
                    && p["clientUserMessageId"] == "second"
                    && p["queuedReason"] == "explicitQueue"
            })
            .unwrap();
        let routed = events
            .iter()
            .position(|(method, p)| {
                *method == "cutex/userInput/routeAccepted" && p["clientUserMessageId"] == "classic"
            })
            .unwrap();
        assert!(queued < routed);
        assert_eq!(records[2]["turnId"], records[0]["turnId"]);
        assert_ne!(records[1]["turnId"], records[0]["turnId"]);
        assert_eq!(records[2]["evidence"], "clientIdEcho");
        assert_eq!(attempts, history);
        assert_eq!(calls[1].method, "turn/steer");
        assert_eq!(calls[1].params["expectedTurnId"], records[0]["turnId"]);
        assert_eq!(
            events
                .iter()
                .filter(|(method, p)| *method == "cutex/userInput/submitted"
                    && p["clientUserMessageId"] == "classic"
                    && p["disposition"] == "steered"
                    && p["turnId"] == records[0]["turnId"])
                .count(),
            1
        );
    } else {
        assert_eq!(
            history, ids,
            "each item must appear exactly once in native history"
        );
    }

    // Record every attempt, even when the runtime refused a steer before
    // mutation. A lost reply or a duplicate acceptance cannot justify retry.
    assert_eq!(calls.len(), attempts.len());
    let mut accepted = Vec::new();
    for (i, (call, id)) in calls.iter().zip(&attempts).enumerate() {
        match call.owner_result.as_ref().unwrap() {
            Ok(()) => accepted.push(id.as_str()),
            Err(error) => {
                assert_eq!(strategy, "auto");
                assert_eq!(id, "classic");
                assert_eq!(call.method, "turn/steer");
                assert_eq!(error, &json!({"code":-32009,"message":"no active turn"}));
                assert!(!accepted.contains(&"classic"));
                assert_eq!(attempts.len(), 4);
                assert!(attempts[i + 1..].iter().any(|later| later == id));
            }
        }
    }
    assert_eq!(accepted, history, "{calls:?}");
    if strategy == "queue" {
        assert_eq!(attempts, ids);
    }
}

#[test]
fn invalid_or_unauthenticated_input_never_acquires_a_receipt() {
    let w = world("ingress-denied");
    let body = json!({"requestId":"denied","method":SUBMIT,"params":params("denied")});
    let path = format!("/v2/sessions/{}/cutex/requests", w.sid(0));
    let (status, _) = daemon::http_request(
        w.daemon.port,
        "invalid-test-bearer",
        "POST",
        &path,
        Some(&body),
    )
    .unwrap();
    assert_eq!(status, 401);
    let invalid = w
        .submit(
            0,
            "invalid",
            "auto",
            json!({"ingress":true,"input":[{"type":"text"}]}),
        )
        .unwrap_err();
    assert_eq!(invalid["status"], 400, "{invalid}");
    let missing = w
        .daemon
        .cutex("cutex.absent", SUBMIT, params("missing"))
        .unwrap_err();
    assert_eq!(missing["status"], 404, "{missing}");
    let count: i64 = db(&w, INGRESS, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .query_row("SELECT COUNT(*) FROM owner_ingress", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 0);
    assert!(sent(&w, 0).is_empty());
}

#[test]
fn insert_rollback_never_reports_success_or_leaves_a_phantom_input() {
    let w = world("ingress-rollback");
    inject(
        &w,
        "CREATE TRIGGER rollback_receipt AFTER INSERT ON owner_ingress
        BEGIN SELECT RAISE(ABORT, 'test: durable write failed'); END;",
    );
    for (id, flags) in [
        ("new", json!({"ingress":true})),
        ("old", json!({"allowHeld":true})),
        ("classic", json!({})),
    ] {
        let error = w.submit(0, id, "auto", flags).unwrap_err();
        assert_eq!(error["status"], 503, "{error}");
        assert_eq!(
            error["body"]["error"]["code"],
            "event_persistence_unavailable"
        );
        assert_eq!(error["body"]["error"]["retryable"], true);
        assert!(row(&w, 0, id).is_none());
    }
    let get = w
        .daemon
        .cutex(
            w.sid(0),
            "cutex/input/get",
            json!({"inputIds":["new","old","classic"]}),
        )
        .unwrap();
    assert_eq!(get["records"], json!([]));
    assert_eq!(get["missing"], json!(["new", "old", "classic"]));
    assert!(sent(&w, 0).is_empty());
    inject(&w, "DROP TRIGGER rollback_receipt");
    w.submit(0, "new", "auto", json!({"ingress":true})).unwrap();
    settled(&w, 0, "new");
    assert_eq!(sent(&w, 0), ["new"]);
}

#[test]
fn a_busy_session_cannot_block_another_or_mix_identical_client_ids() {
    // The fake has already received the request, but Management still owns
    // the first session's lane until the RPC answer. No latency threshold here.
    let w = super::admission_fixture::world(
        "ingress-lanes",
        WorldSpec::new(&[Kind::Codex, Kind::Codex]).script(1, auto(300)),
    );
    let _readers = super::admission_fixture::ready_readers(&w);
    let release = w.fake(0).hold_next_start_reply();
    block_claims(&w);
    w.submit(0, "head", "auto", json!({"ingress":true}))
        .unwrap();
    assert_eq!(w.input_record(0, "head")["state"], "received");
    unblock(&w);
    w.fake(0).wait_call("turn/start", 1, T);
    let dispatching = row(&w, 0, "head").unwrap();
    assert_eq!(dispatching["state"], "dispatching", "{dispatching}");
    let blocked = w
        .submit(0, "shared", "queue", json!({"ingress":true}))
        .unwrap();
    assert_eq!(blocked["disposition"], "received");
    assert_eq!(w.input_record(0, "shared")["state"], "received");
    let other = w
        .submit(
            1,
            "shared",
            "auto",
            json!({"ingress":true,
        "input":[{"type":"text","text":"other session","text_elements":[]}]}),
        )
        .unwrap();
    assert_eq!(other["disposition"], "received");
    settled(&w, 1, "shared");
    assert_eq!(row(&w, 0, "head").unwrap(), dispatching);
    assert_eq!(row(&w, 0, "shared").unwrap()["state"], "received");
    assert_eq!(sent(&w, 0), ["head"]);
    assert_eq!(sent(&w, 1), ["shared"]);
    assert_eq!(
        w.fake(1).calls_of("turn/start")[0].params["input"][0]["text"],
        "other session"
    );
    release
        .send(())
        .expect("other session must settle before the first reply");
    handed_off(&w, 0, "head");
    handed_off(&w, 0, "shared");
    wait_state("waiting", || w.input_record(0, "shared"));
    w.fake(0).complete("completed");
    settled(&w, 0, "shared");
    assert_eq!(sent(&w, 0), ["head", "shared"]);
    assert_eq!(
        w.fake(0).calls_of("turn/start")[1].params["input"][0]["text"],
        "shared"
    );
}

#[test]
fn restart_recovers_unclaimed_and_claimed_before_io_in_order_once() {
    for new_client in [false, true] {
        recover_desktop_receipts(new_client);
    }
}

fn recover_desktop_receipts(new_client: bool) {
    let mut w = world(if new_client {
        "ingress-recover-new"
    } else {
        "ingress-recover-r328"
    });
    block_claims(&w);
    let ids = ["claimed", "received"];
    for id in ids {
        let receipt = w
            .submit(0, id, "queue", desktop_options(new_client))
            .unwrap();
        no_delivery(&receipt);
        assert_eq!(
            receipt["disposition"],
            if new_client { "received" } else { "held" }
        );
        if new_client {
            assert_eq!(receipt["durable"], true);
        } else {
            assert_eq!(receipt["heldBy"], "ownerIngress");
        }
        assert_eq!(row(&w, 0, id).unwrap()["params"]["startIfOffline"], true);
        assert_eq!(w.input_record(0, id)["state"], "received");
    }
    // Kill this private Management process after durable acknowledgement,
    // before any reservation. Recreate the adjacent crash point for the head
    // by advancing its claim only, while Management is down.
    w.daemon.stop_management();
    unblock(&w);
    inject(
        &w,
        "UPDATE owner_ingress SET state='dispatching' WHERE client_user_message_id='claimed'",
    );
    assert_eq!(row(&w, 0, ids[0]).unwrap()["state"], "dispatching");
    assert_eq!(row(&w, 0, ids[1]).unwrap()["state"], "received");
    assert!(sent(&w, 0).is_empty());

    for _ in 0..2 {
        w.daemon.start();
        w.daemon.wait_connected(w.sid(0), T);
        for id in ids {
            handed_off(&w, 0, id);
            settled(&w, 0, id);
        }
        assert_eq!(sent(&w, 0), ids);
        w.daemon.wait_active_turn(w.sid(0), false, T);
        w.daemon.stop_management();
    }
}

// Each submit has a fresh HTTP request ID. Switching receipt format keeps
// the intent, but adding/removing automatic startup changes delivery policy.
fn assert_terminal_retries(w: &World, id: &str, stored: &Value, auto_start: bool, code: &str) {
    let calls = sent(w, 0);
    for new_client in [true, false] {
        let bare = if new_client {
            json!({"ingress":true})
        } else {
            json!({"allowHeld":true})
        };
        let desktop = desktop_options(new_client);
        let (same, changed) = if auto_start {
            (desktop, bare)
        } else {
            (bare, desktop)
        };
        for (flags, expected) in [(same, code), (changed, "idempotency_conflict")] {
            let error = w.submit(0, id, "auto", flags).unwrap_err();
            assert_eq!(error["status"], 409, "{error}");
            assert_eq!(error["body"]["error"]["code"], expected, "{error}");
            assert_eq!(error["body"]["error"]["retryable"], false, "{error}");
            assert_eq!(&row(w, 0, id).unwrap(), stored);
            assert_eq!(sent(w, 0), calls, "retry must never reach the runtime");
        }
    }
}

fn assert_unknown_retries(w: &World, id: &str, initial: &Value, auto_start: bool) {
    let stored = row(w, 0, id).unwrap();
    assert_eq!(stored["sequence"], initial["sequence"]);
    assert_eq!(stored["state"], "uncertain");
    assert_terminal_retries(w, id, &stored, auto_start, "request_outcome_unknown");
}

#[derive(Clone, Copy, Debug)]
enum SenderAtCrash {
    Ingress { stale_ledger: bool },
    Held { ledger: bool },
}

fn held_inputs(w: &World) -> Vec<Value> {
    let path = w
        .daemon
        .home
        .config_dir
        .join("runtime/management-v2/owner-held-inputs.json");
    let file: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    file["inputs"].as_array().unwrap().clone()
}

fn crash_without_native_reply(delivery: &str, sender: SenderAtCrash) -> (World, Value) {
    let id = "unresolved";
    let stale_ledger = matches!(sender, SenderAtCrash::Ingress { stale_ledger: true });
    let ledger = !matches!(sender, SenderAtCrash::Held { ledger: false });
    let mut script = Script::default();
    // Park the refusal itself. The fake has no accepted history and the
    // daemon cannot observe a definite refusal before it is killed.
    script.refuse.insert(
        id.into(),
        json!({"code":-32000,"message":"unobserved refusal"}),
    );
    let scenario = match sender {
        SenderAtCrash::Ingress { .. } => format!("ingress-{delivery}-stale-ledger-{stale_ledger}"),
        SenderAtCrash::Held { .. } => format!("ingress-held-restart-{delivery}"),
    };
    let mut w = super::admission_fixture::world(
        &scenario,
        WorldSpec::new(&[Kind::Codex])
            .ledger(ledger)
            .script(0, script),
    );
    w.daemon.wait_active_turn(w.sid(0), false, T);
    let readers = super::admission_fixture::ready_readers(&w);
    let release = w.fake(0).hold_next_start_reply();
    // For direct dispatch start with a verified Ask snapshot and let the
    // receipt mirror finish first. To force the other interleaving, make
    // admission defer until the ingress worker has durably handed off.
    let deferred =
        matches!(sender, SenderAtCrash::Held { .. }).then(|| super::admission_fixture::defer(&w));
    block_claims(&w);
    // Each C-010 state sees both desktop protocols across the stale and
    // rapid restarts. The legacy receipt has no sequence on the wire.
    let new_client = (delivery == "unknown") == stale_ledger;
    let receipt = w
        .submit(0, id, "auto", desktop_options(new_client))
        .unwrap();
    no_delivery(&receipt);
    if ledger {
        let mirrored = w.input_record(0, id);
        assert_eq!(mirrored["state"], "received", "{mirrored}");
    } else {
        assert!(!has_feature(&w, "input-ledger-v1"));
        assert_eq!(row(&w, 0, id).unwrap()["state"], "received");
    }
    unblock(&w);
    if let Some(blocked) = deferred {
        let handoff = handed_off(&w, 0, id);
        assert_eq!(
            handoff["outcome"],
            json!({"disposition":"held","heldBy":"hostBusy"}),
            "{handoff}"
        );
        if ledger {
            w.wait_state(id, "held{hostBusy}", T);
        }
        super::admission_fixture::assert_unsent(&w, &[id]);
        blocked.restore();
    }
    w.fake(0).wait_call("turn/start", 1, T);
    let before = row(&w, 0, id).unwrap();
    eprintln!(
        "before crash {sender:?}/{delivery}, outcome={}",
        before["outcome"]
    );
    match sender {
        SenderAtCrash::Ingress { .. } => {
            assert_eq!(before["state"], "dispatching", "{sender:?}: {before}");
            assert!(before["outcome"].is_null(), "{before}");
        }
        SenderAtCrash::Held { .. } => {
            assert_eq!(before["state"], "handedOff", "{sender:?}: {before}");
            assert_eq!(before["outcome"]["heldBy"], "hostBusy", "{before}");
            if !ledger {
                // C-010 is already Sending, but a worker still owns it.
                held_recovery::assert_original_receipts(&w, id, &before);
            }
        }
    }
    w.daemon.stop_management();
    drop(readers);
    release
        .send(())
        .expect("native reply must still be parked at process death");
    assert_eq!(row(&w, 0, id).unwrap(), before);
    assert_eq!(before["params"]["startIfOffline"], true);
    if new_client {
        assert_eq!(receipt["disposition"], "received");
        assert_eq!(receipt["sequence"], before["sequence"]);
    } else {
        assert_eq!(receipt["disposition"], "held");
        assert_eq!(receipt["heldBy"], "ownerIngress");
    }
    assert_eq!(sent(&w, 0), [id]);
    assert!(w.fake(0).turns().is_empty());
    // Simulate downtime longer than C-010's manual-resend grace period.
    // Keep both the indexed state and the authoritative serialized state.
    // If the worker treats recovery as owner retry, idle history now permits
    // another turn/start, which this test must catch.
    let now = chrono::Utc::now();
    let earlier = match sender {
        SenderAtCrash::Ingress { .. } => now - chrono::Duration::minutes(2),
        SenderAtCrash::Held { .. } => {
            // C-010 is past its 30 s grace while the actual held head
            // still has budget. Leave its identity and deadline untouched.
            let held = held_inputs(&w);
            assert_eq!(held.len(), 1, "{held:?}");
            assert_eq!(held[0]["clientUserMessageId"], id);
            assert_eq!(held[0]["managementRequestId"], before["request"]);
            assert_eq!(held[0]["heldBy"], "hostBusy");
            let deadline =
                chrono::DateTime::parse_from_rfc3339(held[0]["deadline"].as_str().unwrap())
                    .unwrap();
            assert!(deadline > now, "expired before restart: {held:?}");
            now - chrono::Duration::seconds(45)
        }
    };
    let since = earlier.to_rfc3339();
    let changed = db(&w,SOURCE,OpenFlags::SQLITE_OPEN_READ_WRITE).execute(
        "UPDATE owner_identities SET delivery=?1,
            data=CAST(json_set(CAST(data AS TEXT),'$.delivery.state',?1,'$.delivery.since',?2) AS BLOB)
          WHERE session=?3 AND id=?4 AND delivery='sending'
            AND json_extract(CAST(data AS TEXT),'$.delivery.state')='sending'",
        [delivery, &since, w.sid(0), id]).unwrap();
    assert_eq!(changed, 1, "must hit an actual pre-IO sending reservation");
    if stale_ledger {
        // Also exercise actual downtime. Age the indexed and serialized
        // clocks together, leaving the process-death evidence intact.
        let due = earlier + chrono::Duration::seconds(30);
        let changed = db(&w, "input-ledger.sqlite3", OpenFlags::SQLITE_OPEN_READ_WRITE)
            .execute("UPDATE input_ledger SET updated_at_ms=?1,deadline_ms=?2,
                record_json=json_set(record_json,'$.createdAt',?3,'$.since',?3,'$.updatedAt',?3,'$.deadline',?4)
                WHERE session=?5 AND input_id=?6 AND state='sending'
                AND json_extract(record_json,'$.state')='sending'",
                rusqlite::params![earlier.timestamp_millis(), due.timestamp_millis(), since, due.to_rfc3339(), w.sid(0), id]).unwrap();
        assert_eq!(changed, 1);
    }
    w.fake(0).script(|s| s.refuse.clear());
    (w, before)
}

fn restart_without_native_reply(delivery: &str, stale_ledger: bool) {
    let id = "unresolved";
    let (mut w, before) =
        crash_without_native_reply(delivery, SenderAtCrash::Ingress { stale_ledger });
    w.daemon.start();
    w.daemon.wait_connected(w.sid(0), T);
    let new_client = (delivery == "unknown") == stale_ledger;
    let recovered = wait_state("uncertain", || {
        assert_eq!(sent(&w, 0), [id], "recovery must not resend");
        row(&w, 0, id).unwrap()
    });
    assert_eq!(
        recovered["outcome"]["reason"], "interruptedAfterSending",
        "{recovered}"
    );
    let record = wait_state("uncertain", || w.input_record(0, id));
    assert_eq!(record["reason"], "outcomeUnknown", "{record}");
    assert_unknown_retries(&w, id, &before, true);
    // A following real message must still progress. Use it as the barrier
    // for observing whether the duplicate or the failed worker was retried.
    w.submit(0, "following", "auto", desktop_options(new_client))
        .unwrap();
    settled(&w, 0, "following");
    assert_eq!(sent(&w, 0), [id, "following"]);
    assert_eq!(w.input_record(0, id)["state"], "uncertain");
    if stale_ledger {
        handed_off(&w, 0, "following");
        w.daemon.stop_management();
        // The old reader can retain the C-010 Sending or Unknown. Removing just
        // that identity must turn the very same ingress row into a blocker.
        assert_rollback(&w, id, true);
        let changed = db(&w, SOURCE, OpenFlags::SQLITE_OPEN_READ_WRITE)
            .execute(
                "DELETE FROM owner_identities WHERE session=?1 AND id=?2 AND delivery=?3
                AND json_extract(CAST(data AS TEXT),'$.delivery.state')=?3",
                [w.sid(0), id, delivery],
            )
            .unwrap();
        assert_eq!(changed, 1);
        assert_rollback(&w, id, false);
    }
}

#[test]
fn restart_does_not_replay_stale_sending() {
    restart_without_native_reply("sending", true);
}

#[test]
fn restart_does_not_replay_stale_unknown() {
    restart_without_native_reply("unknown", true);
}

// Keep the original rapid restart checks too. A fresh ledger timestamp is
// not evidence that this process performed the interrupted operation.
#[test]
fn rapid_restart_does_not_leave_sending_open() {
    restart_without_native_reply("sending", false);
}

#[test]
fn rapid_restart_does_not_leave_unknown_open() {
    restart_without_native_reply("unknown", false);
}

// These retain their original names for targeted runs. The full held
// recovery matrix also exercises expiry and a disconnected runtime.
#[path = "held_recovery.rs"]
mod held_recovery;

#[test]
fn restart_held_worker_does_not_replay_stale_sending() {
    held_recovery::readable_unresolved("sending");
}

#[test]
fn restart_held_worker_does_not_replay_stale_unknown() {
    held_recovery::readable_unresolved("unknown");
}

#[test]
fn permission_to_dispatch_is_rechecked_after_the_session_is_retired() {
    let mut w = world("ingress-retired");
    block_claims(&w);
    let id = "was-active";
    w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    assert_eq!(w.input_record(0, id)["state"], "received");
    w.daemon.stop_management();
    // Change the authoritative session row only while this daemon is down.
    // Hiding it is insufficient: authenticated owners can address hidden IDs.
    let path = w.daemon.home.config_dir.join("cutex-sessions.json");
    cutex::session::store::with_locked_session_rows(&path, |rows| {
        let record = rows.session_mut(w.sid(0)).unwrap();
        record.archive_state = cutex::session::model::CutexSessionArchiveState::Retired;
        record.retired_at = Some(chrono::Utc::now().to_rfc3339());
        record.app_server_runtime = None;
        record.runtime_pid = None;
        record.current_runtime_agent_id = None;
        rows.commit()?;
        Ok(())
    })
    .unwrap();
    unblock(&w);
    w.daemon.start();
    let failed = wait_state("failed", || row(&w, 0, id).unwrap());
    assert_eq!(failed["outcome"]["code"], "session_not_found");
    let denied = w
        .submit(0, "after", "auto", json!({"ingress":true}))
        .unwrap_err();
    assert_eq!(denied["status"], 404, "{denied}");
    assert!(row(&w, 0, "after").is_none());
    assert!(sent(&w, 0).is_empty());
}

#[test]
fn a_pause_between_receipt_and_dispatch_blocks_io_until_resume() {
    let w = World::start(
        "ingress-paused",
        WorldSpec::new(&[Kind::Codex])
            .persistent(0)
            .script(0, auto(300)),
    );
    block_claims(&w);
    w.submit(0, "paused", "auto", json!({"ingress":true}))
        .unwrap();
    let pause = w
        .daemon
        .cutex(w.sid(0), "cutex/agent/pause", json!({}))
        .unwrap();
    assert_eq!(pause["changed"], true, "{pause}");
    unblock(&w);
    let waiting = wait_state("waiting", || w.input_record(0, "paused"));
    assert_eq!(waiting["reason"], "paused", "{waiting}");
    assert!(sent(&w, 0).is_empty());
    w.daemon
        .cutex(w.sid(0), "cutex/agent/resume", json!({}))
        .unwrap();
    settled(&w, 0, "paused");
    assert_eq!(sent(&w, 0), ["paused"]);
}

#[test]
fn migration_refuses_new_input_without_a_receipt_and_can_be_retried() {
    let w = world("ingress-migrate");
    let set_hold = migration_hold(&w);
    set_hold(true);
    let error = w
        .submit(0, "moving", "auto", json!({"ingress":true}))
        .unwrap_err();
    assert_eq!(error["status"], 409, "{error}");
    assert_eq!(
        error["body"]["error"]["code"],
        "workspace_migration_in_progress"
    );
    assert!(row(&w, 0, "moving").is_none());
    assert!(sent(&w, 0).is_empty());
    set_hold(false);
    w.submit(0, "moving", "auto", json!({"ingress":true}))
        .unwrap();
    settled(&w, 0, "moving");
    assert_eq!(sent(&w, 0), ["moving"]);
}

#[test]
fn disposal_after_receipt_prevents_dispatch_and_duplicate_resurrection() {
    let w = world("ingress-disposed");
    block_claims(&w);
    let id = "withdrawn";
    w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    let decision = w
        .daemon
        .cutex(w.sid(0), "cutex/input/dispose", json!({"inputId":id}))
        .unwrap();
    assert_eq!(decision["inputId"], id);
    unblock(&w);
    let failed = wait_state("failed", || row(&w, 0, id).unwrap());
    assert_eq!(failed["outcome"]["code"], "input_disposed");
    assert_terminal_retries(&w, id, &failed, false, "input_disposed");
    wait_state("discarded", || w.input_record(0, id));
    assert!(sent(&w, 0).is_empty());
}

#[test]
fn ledger_off_still_has_a_durable_receipt_and_exactly_one_native_attempt() {
    let w = World::start(
        "ingress-no-ledger",
        WorldSpec::new(&[Kind::Codex]).ledger(false),
    );
    assert!(!has_feature(&w, "input-ledger-v1"));
    block_claims(&w);
    let id = "without-ledger";
    let first = w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    no_delivery(&first);
    assert_eq!(first["durable"], true);
    assert!(first.get("input").is_none());
    let record = row(&w, 0, id).unwrap();
    assert_eq!(record["state"], "received");
    assert_eq!(record["sequence"], first["sequence"]);
    let old = w.submit(0, id, "auto", json!({"allowHeld":true})).unwrap();
    assert_eq!(old["heldBy"], "ownerIngress");
    assert_eq!(row(&w, 0, id).unwrap(), record);
    unblock(&w);
    assert_eq!(handed_off(&w, 0, id)["outcome"]["disposition"], "started");
    assert_eq!(sent(&w, 0), [id]);
}

#[test]
fn interrupt_keeps_its_turn_precondition_and_cannot_replay_after_restart() {
    let mut w = world("ingress-interrupt");
    let old_turn = w.fake(0).begin_turn();
    w.daemon.wait_active_turn(w.sid(0), true, T);
    let reply = w
        .submit(
            0,
            "interrupt",
            "interrupt",
            json!({
        "ingress":true,"expectedTurnId":old_turn}),
        )
        .unwrap();
    no_delivery(&reply);
    assert_eq!(reply["disposition"], "received", "{reply}");
    let dispatched = handed_off(&w, 0, "interrupt");
    assert_eq!(dispatched["sequence"], reply["sequence"]);
    assert_eq!(dispatched["params"]["expectedTurnId"], old_turn);
    assert_eq!(dispatched["outcome"]["disposition"], "started");
    settled(&w, 0, "interrupt");
    w.daemon.wait_active_turn(w.sid(0), false, T);
    let later = w.fake(0).begin_turn();
    w.daemon.wait_active_turn(w.sid(0), true, T);
    w.daemon.restart();
    w.daemon.wait_connected(w.sid(0), T);
    w.daemon.wait_active_turn(w.sid(0), true, T);
    let stale = w
        .submit(
            0,
            "stale",
            "interrupt",
            json!({
        "allowHeld":true,"expectedTurnId":old_turn}),
        )
        .unwrap();
    no_delivery(&stale);
    assert_eq!(stale["disposition"], "held");
    assert_eq!(stale["heldBy"], "ownerIngress");
    let failed = wait_state("failed", || row(&w, 0, "stale").unwrap());
    assert_eq!(failed["params"]["expectedTurnId"], old_turn);
    assert_eq!(failed["outcome"]["code"], "turn_conflict", "{failed}");
    wait_state("failed", || w.input_record(0, "stale"));
    assert_eq!(w.daemon.active_turn(w.sid(0)), Some(later));
    let calls = w.fake(0).calls_of("turn/interrupt");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].params["turnId"], old_turn);
    assert_eq!(sent(&w, 0), ["interrupt"]);
}

pub(super) fn post_interrupt_receipt(w: &World, body: &Value) -> (u16, Value) {
    daemon::http_request_with_headers(
        w.daemon.port, &w.daemon.token, "POST",
        &format!("/v2/sessions/{}/cutex/requests", w.sid(0)),
        &[("X-Cutex-Interrupt-Receipt", "1".into())], Some(body),
    ).unwrap()
}

#[test]
fn standalone_interrupt_respects_device_scope_and_earlier_owner_input() {
    use cutex::management::client_tokens::{ClientTokenStore, DeviceScope};
    use cutex::management::users::{UserStore, OWNER};

    let w = world("standalone-interrupt-order");
    let path = format!("/v2/sessions/{}/cutex/requests", w.sid(0));
    let body = json!({"requestId":"ordered-interrupt","method":"cutex/input/interruptSend",
        "params":{"inputId":"missing","expectedRev":1,"expectedTurnId":"original",
            "expectedRuntimeGeneration":1}});
    let clients = ClientTokenStore::at(w.daemon.home.config_dir.join("management-clients"));
    let chat = clients.issue_scoped("chat-only", DeviceScope::Chat).unwrap();
    UserStore::beside(&clients).bind_token(&chat.token_id, Some(OWNER), "root").unwrap();
    let send = |token: &str, headers: &[(&str, String)]| {
        daemon::http_request_with_headers(w.daemon.port, token, "POST", &path, headers, Some(&body)).unwrap()
    };
    let opt_in = [("X-Cutex-Interrupt-Receipt", "1".into())];
    for headers in [&[][..], &opt_in[..]] {
        assert_eq!(send("invalid-test-bearer", headers).0, 401);
        assert_eq!(send(&chat.token, headers).0, 403);
    }

    block_claims(&w);
    let receipt = w.submit(0, "earlier", "auto", json!({"ingress":true})).unwrap();
    assert_eq!(receipt["disposition"], "received");
    let (status, busy) = post(&w, &body);
    assert_eq!(status, 503, "{busy}");
    assert_eq!(busy["error"]["code"], "owner_input_backlog_pending");
    assert_eq!(busy["error"]["retryable"], true);
    assert_eq!(row(&w, 0, "earlier").unwrap()["state"], "received");
    assert!(sent(&w, 0).is_empty());
    unblock(&w);
    handed_off(&w, 0, "earlier");

    // The transient refusal released this request ID. An unknown header
    // value still returns the synchronous error and can be replayed as such.
    let (status, reply) = send(&w.daemon.token, &[("X-Cutex-Interrupt-Receipt", "0".into())]);
    assert_eq!(status, 404, "{reply}");
    assert_eq!(reply["error"]["code"], "input_not_found");
    assert_eq!(post(&w, &body), (status, reply));
    assert_eq!(post_interrupt_receipt(&w, &body).0, 409);
    assert_eq!(sent(&w, 0), ["earlier"]);
    assert!(w.fake(0).calls_of("turn/interrupt").is_empty());
}

#[test]
fn interrupt_send_reuses_the_unread_ingress_identity_under_revision_guard() {
    let script = Script {
        pending_steer: true,
        ..auto(300)
    };
    let w = World::start(
        "ingress-interrupt-send",
        WorldSpec::new(&[Kind::Codex]).script(0, script),
    );
    let turn = w.fake(0).begin_turn();
    w.daemon.wait_active_turn(w.sid(0), true, T);
    let id = "unread";
    let receipt = w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    handed_off(&w, 0, id);
    let record = wait_state("accepted", || w.input_record(0, id));
    let list = w
        .daemon
        .cutex(w.sid(0), "cutex/input/list", json!({}))
        .unwrap();
    let rev = record["rev"].as_u64().unwrap();
    let interrupt = |request: &str, revision: u64, terminal: &str| {
        let body = json!({"requestId":request,"method":"cutex/input/interruptSend",
            "params":{"inputId":id,"expectedRev":revision,"expectedTurnId":turn,
            "expectedRuntimeGeneration":list["delivery"]["runtimeGeneration"]}});
        validate_cutex_request(&body).unwrap();
        let (status, reply) = post_interrupt_receipt(&w, &body);
        assert_eq!(status, 200, "{reply}");
        validate_cutex_response(&reply).unwrap();
        let command = &reply["cutex"]["result"];
        assert_eq!(command["disposition"], "received");
        assert_eq!(command["requestId"], request);
        assert_eq!(command["durable"], true);
        assert_eq!(command["appServerAccepted"], false);
        assert!(command["sequence"].as_u64().unwrap() > receipt["sequence"].as_u64().unwrap());
        let status = wait_state(terminal, || {
            let read = json!({"requestId":uuid::Uuid::new_v4().to_string(),"method":"cutex/input/get",
                "params":{"interruptRequestId":request}});
            let (status, response) = post(&w, &read);
            assert_eq!(status, 200, "{response}");
            validate_cutex_response(&response).unwrap();
            let current = &response["cutex"]["result"];
            assert_eq!(current["requestId"], request);
            assert_eq!(current["sequence"], command["sequence"]);
            current.clone()
        });
        assert_eq!(post_interrupt_receipt(&w, &body), (200, reply));
        // A header-less replay may not leak the negotiated receipt or send again.
        let (code, conflict) = post(&w, &body);
        assert_eq!(code, 409, "{conflict}");
        assert_eq!(conflict["error"]["code"], "idempotency_conflict");
        status["outcome"].clone()
    };
    let rejected = interrupt("stale-revision", rev - 1, "failed");
    assert_eq!(rejected["code"], "revision_conflict", "{rejected}");
    assert_eq!(rejected["outcomeUnknown"], false);
    assert_eq!(w.input_record(0, id)["rev"], rev);
    assert!(w.fake(0).calls_of("turn/interrupt").is_empty());
    let result = interrupt("original-revision", rev, "handedOff");
    assert_eq!(result["outcome"], "interrupted", "{result}");
    assert_eq!(result["interruptedTurnId"], turn);
    settled(&w, 0, id);
    assert_eq!(row(&w, 0, id).unwrap()["sequence"], receipt["sequence"]);
    assert_eq!(w.fake(0).calls_of("turn/interrupt").len(), 1);
    assert_eq!(w.fake(0).calls_of("turn/steer").len(), 1);
    assert_eq!(w.fake(0).calls_of("turn/start").len(), 1);
    assert_eq!(sent(&w, 0), [id, id]);
}

#[test]
fn a_full_session_releases_the_http_request_for_an_identical_retry() {
    let w = world("ingress-full");
    block_claims(&w);
    let first = w
        .submit(0, "seed", "auto", json!({"ingress":true}))
        .unwrap();
    // Fill only this private store; the saturation/load gate lives elsewhere.
    inject(
        &w,
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<255)
        INSERT INTO owner_ingress(session,client_user_message_id,seq,management_request_id,
            thread_id,strategy,body_sha256,params,received_at,state,updated_at)
        SELECT session,'filler-'||i,seq+i,'req-'||i,thread_id,strategy,body_sha256,
            json_set(params,'$.clientUserMessageId','filler-'||i),received_at,state,updated_at
        FROM owner_ingress,n WHERE client_user_message_id='seed'",
    );
    let replay = w
        .submit(0, "seed", "auto", json!({"ingress":true}))
        .unwrap();
    assert_eq!(replay["sequence"], first["sequence"]);
    let body = json!({"requestId":"retry-after-full","method":SUBMIT,"params":params("last")});
    let (status, failure) = post(&w, &body);
    assert_eq!(status, 503, "{failure}");
    assert_eq!(failure["error"]["code"], "owner_input_backlog_full");
    assert_eq!(failure["error"]["retryable"], true);
    assert!(row(&w, 0, "last").is_none());
    inject(
        &w,
        "DELETE FROM owner_ingress WHERE client_user_message_id LIKE 'filler-%'",
    );
    let (status, accepted) = post(&w, &body);
    assert_eq!(status, 200, "{accepted}");
    assert_eq!(accepted["cutex"]["result"]["disposition"], "received");
    unblock(&w);
    settled(&w, 0, "last");
    assert_eq!(sent(&w, 0), ["seed", "last"]);
}

#[test]
fn legacy_point_read_has_no_gap_after_a_lost_ledger_mirror() {
    let w = world("ingress-mirror");
    block_claims(&w);
    let id = "mirror-lost";
    let lookup = || {
        w.daemon
            .cutex(w.sid(0), "cutex/input/get", json!({"inputIds":[id]}))
            .unwrap()
    };
    assert_eq!(lookup()["missing"], json!([id]));
    let ledger = db(
        &w,
        "input-ledger.sqlite3",
        OpenFlags::SQLITE_OPEN_READ_WRITE,
    );
    ledger
        .execute_batch(
            "CREATE TRIGGER skip_mirror BEFORE INSERT ON input_ledger
        WHEN NEW.input_id='mirror-lost' BEGIN SELECT RAISE(ABORT,'test: mirror unavailable'); END;",
        )
        .unwrap();
    let legacy = w.submit(0, id, "auto", json!({"allowHeld":true})).unwrap();
    let error = w
        .daemon
        .cutex(w.sid(0), "cutex/input/get", json!({"inputIds":[id]}))
        .unwrap_err();
    assert_eq!(error["status"], 503, "{error}");
    assert_eq!(
        error["body"]["error"]["code"],
        "event_persistence_unavailable"
    );
    assert_eq!(error["body"]["error"]["retryable"], true);
    ledger.execute_batch("DROP TRIGGER skip_mirror").unwrap();
    // r328 reads immediately by the client's original ID when the result
    // has no embedded record. Do not let a later dispatch repair this read.
    let got = lookup();
    no_delivery(&legacy);
    assert_eq!(legacy["heldBy"], "ownerIngress");
    assert_eq!(got["missing"], json!([]), "{got}");
    assert_eq!(got["records"][0]["inputId"], id);
    assert_eq!(got["records"][0]["state"], "received");
    assert_eq!(row(&w, 0, id).unwrap()["state"], "received");
    assert!(sent(&w, 0).is_empty());
    unblock(&w);
    settled(&w, 0, id);
    assert_eq!(sent(&w, 0), [id]);
}

#[test]
fn a_definite_native_refusal_reaches_a_visible_failure() {
    let w = super::admission_fixture::world(
        "ingress-refused",
        WorldSpec::new(&[Kind::Codex]).script(0, auto(300)),
    );
    let _readers = super::admission_fixture::ready_readers(&w);
    let id = "rejected";
    w.fake(0).script(|s| {
        s.refuse.insert(
            id.into(),
            json!({"code":-32602,"message":"fixture input rejected"}),
        );
    });
    let receipt = w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    assert_eq!(receipt["disposition"], "received");
    no_delivery(&receipt);
    let failed = wait_state("failed", || row(&w, 0, id).unwrap());
    assert_eq!(
        failed["outcome"]["code"], "native_request_failed",
        "{failed}"
    );
    let record = wait_state("failed", || w.input_record(0, id));
    assert_eq!(record["reason"], "runtimeRefused");
    assert_eq!(record["inputId"], receipt["inputId"]);
    assert!(w.fake(0).turns().is_empty());
    let attempts = sent(&w, 0);
    assert!(!attempts.is_empty());
    w.fake(0).script(|s| s.refuse.clear());
    retry_failed(&w, id, &failed);
    let mut expected = attempts;
    expected.push(id.into());
    assert_eq!(sent(&w, 0), expected);
}

#[test]
fn an_explicit_unknown_outcome_is_not_a_definite_refusal_or_a_retry() {
    let mut w = super::admission_fixture::world(
        "ingress-uncertain",
        WorldSpec::new(&[Kind::Codex]).script(0, auto(300)),
    );
    let readers = super::admission_fixture::ready_readers(&w);
    let id = "unknown";
    w.fake(0).script(|s| {
        s.refuse.insert(
            id.into(),
            json!({"code":-32000,"message":"outcome unavailable",
            "data":{"outcomeUnknown":true}}),
        );
    });
    let initial = w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    wait_state("uncertain", || row(&w, 0, id).unwrap());
    wait_state("uncertain", || w.input_record(0, id));
    assert_eq!(sent(&w, 0), [id]);
    w.fake(0).script(|s| s.refuse.clear());
    assert_unknown_retries(&w, id, &initial, false);
    assert_eq!(sent(&w, 0), [id]);
    drop(readers);
    w.daemon.restart();
    w.daemon.wait_connected(w.sid(0), T);
    assert_unknown_retries(&w, id, &initial, false);
    w.submit(0, "barrier", "queue", json!({"ingress":true}))
        .unwrap();
    settled(&w, 0, "barrier");
    assert_eq!(sent(&w, 0), [id, "barrier"]);
    assert_eq!(row(&w, 0, id).unwrap()["state"], "uncertain");
    assert_eq!(w.input_record(0, id)["state"], "uncertain");
}

#[test]
fn revoked_owner_device_cannot_dispatch_a_previously_received_message() {
    check_device_revocation(false);
}

#[test]
fn owner_device_reduced_to_read_cannot_dispatch_a_previously_received_message() {
    check_device_revocation(true);
}

fn check_device_revocation(read_only: bool) {
    use cutex::management::client_tokens::{ClientTokenStore, DeviceScope};
    use cutex::management::users::{UserStore, OWNER};

    let w = world(if read_only {
        "ingress-read-only"
    } else {
        "ingress-unbound"
    });
    // Only the throwaway client store beside this world's session DB.
    // Never use the process default store, or log the issued test bearer.
    let clients = ClientTokenStore::at(w.daemon.home.config_dir.join("management-clients"));
    let users = UserStore::beside(&clients);
    let client = clients
        .issue_scoped("ingress-fixture", DeviceScope::Chat)
        .unwrap();
    users
        .bind_token(&client.token_id, Some(OWNER), "root")
        .unwrap();
    let path = format!("/v2/sessions/{}/cutex/requests", w.sid(0));
    let submit = |id: &str| {
        daemon::http_request(
            w.daemon.port,
            &client.token,
            "POST",
            &path,
            Some(&json!({"requestId":id,"method":SUBMIT,"params":params(id)})),
        )
        .unwrap()
    };
    block_claims(&w);
    let (status, receipt) = submit("before-revocation");
    assert_eq!(status, 200);
    assert_eq!(receipt["cutex"]["result"]["disposition"], "received");
    assert_eq!(w.input_record(0, "before-revocation")["state"], "received");
    let code = if read_only {
        assert_eq!(
            clients
                .set_scope(&client.token_id, DeviceScope::Read)
                .unwrap(),
            Some((DeviceScope::Chat, DeviceScope::Read))
        );
        "device_scope_denied"
    } else {
        users.bind_token(&client.token_id, None, "root").unwrap();
        "access_pending"
    };
    let (status, denied) = submit("after-revocation");
    assert_eq!(status, 403);
    assert_eq!(denied["error"]["code"], code);
    assert!(row(&w, 0, "after-revocation").is_none());
    unblock(&w);
    // A fresh root message is the FIFO barrier. Revocation may not silently
    // upgrade the earlier device request to the worker's own privileges.
    w.submit(0, "root-barrier", "queue", json!({"ingress":true}))
        .unwrap();
    settled(&w, 0, "root-barrier");
    assert_eq!(sent(&w, 0), ["root-barrier"]);
    let failed = row(&w, 0, "before-revocation").unwrap();
    assert_eq!(failed["state"], "failed");
    assert_eq!(failed["outcome"]["code"], "owner_authorization_revoked");
    wait_state("failed", || w.input_record(0, "before-revocation"));
}

fn migration_hold(w: &World) -> impl Fn(bool) + '_ {
    let path = w.daemon.home.config_dir.join("cutex-sessions.json");
    let migration = uuid::Uuid::new_v4();
    move |held: bool| {
        cutex::session::store::with_locked_session_rows(&path, |rows| {
            let record = rows.session_mut(w.sid(0)).unwrap();
            assert_eq!(record.workspace_migration_id, (!held).then_some(migration));
            record.workspace_migration_id = held.then_some(migration);
            rows.commit()?;
            Ok(())
        })
        .unwrap();
    }
}

#[test]
fn legacy_and_new_receipts_match_the_first_read_for_idle_and_running_turns() {
    let w = world("ingress-matrix");
    block_claims(&w);
    for running in [false, true] {
        if running {
            w.fake(0).begin_turn();
        }
        w.daemon.wait_active_turn(w.sid(0), running, T);
        for strategy in ["auto", "queue"] {
            for legacy in [true, false] {
                let id = format!("matrix-{running}-{strategy}-{legacy}");
                let flags = desktop_options(!legacy);
                let receipt = w.submit(0, &id, strategy, flags).unwrap();
                let record = w.input_record(0, &id);
                no_delivery(&receipt);
                let stored = row(&w, 0, &id).unwrap();
                assert_eq!(stored["state"], "received");
                assert_eq!(stored["params"]["startIfOffline"], true);
                if legacy {
                    assert_eq!(receipt["disposition"], "held");
                    assert_eq!(receipt["heldBy"], "ownerIngress");
                    for key in ["sequence", "durable", "inputId"] {
                        assert!(receipt.get(key).is_none(), "{receipt}");
                    }
                } else {
                    assert_eq!(receipt["disposition"], "received");
                    assert_eq!(receipt["durable"], true);
                    assert_eq!(receipt["inputId"], id);
                    assert_eq!(receipt["sequence"], stored["sequence"]);
                    for key in ["heldBy", "heldSince", "heldUntil"] {
                        assert!(receipt.get(key).is_none(), "{receipt}");
                    }
                }
                let held = legacy && running && strategy == "auto";
                let input = &record;
                assert_eq!(input["inputId"], id);
                assert_eq!(
                    input["surface"],
                    if running || strategy == "queue" {
                        "nextUp"
                    } else {
                        "timeline"
                    },
                    "{id}: {input}"
                );
                assert_eq!(
                    input["state"],
                    if held { "held" } else { "received" },
                    "{id}: {input}"
                );
                assert_eq!(
                    input["reason"],
                    if held {
                        json!("ownerIngress")
                    } else {
                        Value::Null
                    },
                    "{id}: {input}"
                );
            }
        }
    }
    assert!(sent(&w, 0).is_empty());
}

// Retrying a definite failure is an owner decision. Use a new HTTP request,
// the same logical id and body, and check that it actually re-enters FIFO.
fn retry_failed(w: &World, id: &str, failed: &Value) {
    block_claims(w);
    let conflict = w
        .submit(
            0,
            id,
            "auto",
            json!({"ingress":true,"input":[{"type":"text","text":"changed","text_elements":[]}]}),
        )
        .unwrap_err();
    assert_eq!(conflict["status"], 409);
    assert_eq!(conflict["body"]["error"]["code"], "idempotency_conflict");
    assert_eq!(row(w, 0, id).unwrap(), *failed);
    let retry = w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    assert_eq!(retry["disposition"], "received");
    assert_eq!(retry["durable"], true);
    let fresh = row(w, 0, id).unwrap();
    assert_eq!(fresh["state"], "received");
    assert_ne!(fresh["request"], failed["request"]);
    assert_eq!(fresh["sequence"], retry["sequence"]);
    assert!(fresh["sequence"].as_i64().unwrap() > failed["sequence"].as_i64().unwrap());
    assert_eq!(fresh["sha"], failed["sha"]);
    unblock(w);
    handed_off(w, 0, id);
    settled(w, 0, id);
}

fn expire_before_native_io(w: &mut World, id: &str) -> (Value, Value) {
    block_claims(w);
    let legacy = w.submit(0, id, "auto", json!({"allowHeld":true})).unwrap();
    assert_eq!(legacy["heldBy"], "ownerIngress");
    assert_eq!(w.input_record(0, id)["state"], "received");
    w.daemon.stop_management();
    unblock(w);
    let old = (chrono::Utc::now() - chrono::Duration::seconds(90)).to_rfc3339();
    let changed = db(w, INGRESS, OpenFlags::SQLITE_OPEN_READ_WRITE)
        .execute(
            "UPDATE owner_ingress SET received_at=?1,updated_at=?1 WHERE client_user_message_id=?2 AND state='received'",
            [old.as_str(), id],
        )
        .unwrap();
    assert_eq!(changed, 1);
    w.daemon.start();
    w.daemon.wait_connected(w.sid(0), T);
    let failed = wait_state("failed", || {
        assert!(
            sent(w, 0).is_empty(),
            "expired receipt sent without owner retry"
        );
        row(w, 0, id).unwrap()
    });
    assert_eq!(failed["outcome"]["code"], "admission_timeout");
    let record = wait_state("failed", || w.input_record(0, id));
    assert_eq!(record["reason"], "admission_timeout");
    wait_timeout_event(w, id, "ownerIngress");
    assert!(sent(w, 0).is_empty());
    (failed, record)
}

#[test]
fn expired_unclaimed_input_fails_before_native_io_and_only_owner_retry_sends() {
    let mut w = world("ingress-expired");
    let id = "expired";
    let (failed, _) = expire_before_native_io(&mut w, id);
    retry_failed(&w, id, &failed);
    assert_eq!(sent(&w, 0), [id]);
}

#[test]
fn dismiss_from_old_failure_cancels_new_receipt_without_native_delivery() {
    let mut w = world("ingress-dismiss-old-failure");
    let id = "expired";
    let (failed, old) = expire_before_native_io(&mut w, id);
    block_claims(&w);
    let receipt = w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    assert_eq!(receipt["disposition"], "received");
    assert!(receipt["sequence"].as_i64().unwrap() > failed["sequence"].as_i64().unwrap());
    let current = w.input_record(0, id);
    assert!(current["rev"].as_u64().unwrap() > old["rev"].as_u64().unwrap());
    let result = w.daemon.cutex(
        w.sid(0),
        "cutex/input/dismiss",
        json!({"inputId":id, "expectedRev":old["rev"]}),
    ).expect("dismiss by original failed revision");
    assert_eq!(result["records"][0]["state"], "discarded", "{result}");
    unblock(&w);
    let cancelled = wait_state("failed", || row(&w, 0, id).unwrap());
    assert_eq!(cancelled["sequence"], receipt["sequence"]);
    assert_eq!(cancelled["outcome"]["code"], "input_disposed");
    assert_eq!(w.input_record(0, id)["state"], "discarded");
    assert!(sent(&w, 0).is_empty());
}

#[test]
fn owner_stop_after_receipt_parks_the_fifo_until_explicit_resume() {
    let w = world("ingress-stop");
    w.fake(0).begin_turn();
    w.daemon.wait_active_turn(w.sid(0), true, T);
    block_claims(&w);
    let ids = ["before-stop-auto", "before-stop-queue"];
    w.submit(0, ids[0], "auto", json!({"ingress":true}))
        .unwrap();
    w.submit(0, ids[1], "queue", json!({"allowHeld":true}))
        .unwrap();
    for id in ids {
        assert_eq!(row(&w, 0, id).unwrap()["state"], "received");
    }
    w.stop_owner(0);
    unblock(&w);
    for id in ids {
        let parked = handed_off(&w, 0, id);
        assert_eq!(parked["outcome"]["disposition"], "queued");
        assert_eq!(parked["outcome"]["parked"], "stop");
        let record = wait_state("waiting", || w.input_record(0, id));
        assert_eq!(record["surface"], "nextUp", "{record}");
        assert_eq!(record["reason"], "stopHold", "{record}");
    }
    assert!(sent(&w, 0).is_empty());
    w.resume_owner(0);
    for id in ids {
        settled(&w, 0, id);
    }
    assert_eq!(sent(&w, 0), ids);
}

#[test]
fn dispatch_cancels_pending_quota_continue_as_an_owner_message() {
    let w = World::start(
        "ingress-quota",
        WorldSpec::new(&[Kind::Claude]).script(0, auto(400)),
    );
    let store = cutex::management::v2::quota_continue::Store::at(
        w.daemon
            .home
            .config_dir
            .join("runtime/quota-continue/state-v1.json"),
    );
    let now = chrono::Utc::now();
    assert!(store
        .with_state(|state| state.schedule(
            w.sid(0),
            now.timestamp() + 3600,
            None,
            Some("prior".into()),
            1,
            now
        ))
        .unwrap());
    assert!(store.snapshot().unwrap().sessions[w.sid(0)]
        .pending
        .is_some());
    let id = "owner-after-quota";
    w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    handed_off(&w, 0, id);
    let state = store.snapshot().unwrap();
    let entry = &state.sessions[w.sid(0)];
    assert!(entry.pending.is_none());
    let last = entry.last.as_ref().unwrap();
    assert_eq!(last.result, "cancelled");
    assert_eq!(last.reason.as_deref(), Some("ownerMessage"));
    settled(&w, 0, id);
    assert_eq!(sent(&w, 0), [id]);
}

#[test]
fn dispatch_cancels_pending_overload_retry_as_an_owner_message() {
    for defer in [false, true] {
        cancel_overload_at_handoff(defer);
    }
}

fn cancel_overload_at_handoff(defer: bool) {
    let w = super::admission_fixture::world(
        "ingress-overload",
        WorldSpec::new(&[Kind::Codex]).script(0, auto(300)),
    );
    let _readers = super::admission_fixture::ready_readers(&w);
    let store = cutex::management::v2::model_overload_retry::Store::at(
        w.daemon
            .home
            .config_dir
            .join("runtime/model-overload-retry/state-v1.json"),
    );
    let now = chrono::Utc::now();
    let prior =
        json!({"id":"prior","status":"failed","error":{"codexErrorInfo":"serverOverloaded"}});
    store
        .update(|state| {
            assert!(state.terminal(w.sid(0), &w.fake(0).thread, 1, &prior, None, now));
            let plan = state
                .sessions
                .get_mut(w.sid(0))
                .unwrap()
                .plan
                .as_mut()
                .unwrap();
            plan.at = (now + chrono::Duration::hours(1)).to_rfc3339();
        })
        .unwrap();
    assert!(store.snapshot().unwrap().sessions[w.sid(0)].plan.is_some());
    let id = "owner-after-overload";
    let blocked = defer.then(|| super::admission_fixture::defer(&w));
    w.submit(0, id, "auto", json!({"allowHeld":true})).unwrap();
    let receipt = handed_off(&w, 0, id);
    eprintln!(
        "overload cancellation defer={defer}, outcome={}",
        receipt["outcome"]
    );
    // Cancellation must have committed at handoff, even if the worker
    // cannot start the native turn yet.
    let state = store.snapshot().unwrap();
    let entry = &state.sessions[w.sid(0)];
    assert!(entry.plan.is_none() && entry.settlement.is_none());
    let last = entry.last.as_ref().unwrap();
    assert_eq!(last["result"], "cancelled");
    assert_eq!(last["reason"], "ownerMessage");
    if let Some(blocked) = blocked {
        assert_eq!(
            receipt["outcome"],
            json!({"disposition":"held","heldBy":"hostBusy"}),
            "{receipt}"
        );
        super::admission_fixture::assert_unsent(&w, &[id]);
        blocked.restore();
    } else {
        assert_eq!(receipt["outcome"]["disposition"], "started", "{receipt}");
    }
    settled(&w, 0, id);
    assert_eq!(sent(&w, 0), [id]);
}

#[test]
fn unavailable_store_at_start_recovers_without_a_second_restart() {
    let mut w = world("ingress-start-failure");
    block_claims(&w);
    let id = "pending-before-restart";
    w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    w.daemon.stop_management();
    unblock(&w);
    // Make schema initialization fail deterministically (a view cannot be
    // indexed). All rows remain in place. Restore in a single transaction
    // so a concurrent opener never sees an absent table.
    inject(
        &w,
        "BEGIN IMMEDIATE;
        DROP INDEX owner_ingress_open;
        ALTER TABLE owner_ingress RENAME TO parked_ingress;
        CREATE VIEW owner_ingress AS SELECT * FROM parked_ingress;
        COMMIT;",
    );
    w.daemon.start();
    w.daemon.wait_connected(w.sid(0), T);
    let pid = w.daemon.management_pid().unwrap();
    // When the head cannot be read, an ordinary submit must not overtake it.
    let blocked = blocked_classic(&w, "classic-after-recovery");
    assert!(sent(&w, 0).is_empty());
    inject(
        &w,
        "BEGIN IMMEDIATE;
        DROP VIEW owner_ingress;
        ALTER TABLE parked_ingress RENAME TO owner_ingress;
        COMMIT;",
    );
    handed_off(&w, 0, id);
    settled(&w, 0, id);
    assert!(has_feature(&w, "owner-ingress-v1"));
    w.daemon.wait_active_turn(w.sid(0), false, T);
    retry_classic(&w, &blocked);
    let recovered = handed_off(&w, 0, "classic-after-recovery");
    assert_eq!(recovered["request"], blocked["requestId"]);
    let reply = &recovered["outcome"];
    if reply["disposition"] == "queued" {
        // The receipt is independent of the later queue outcome. Inspect
        // the actual admission event and queue instead of the HTTP reply.
        assert!(w.wait(T, |trace| trace.entries.iter().any(|event| {
            let p = &event.payload["params"];
            event.source == "session"
                && event.payload["method"] == "cutex/userInput/queued"
                && p["clientUserMessageId"] == "classic-after-recovery"
                && p["queuedReason"] == "hostBusy"
                && p["queueId"].is_string()
        })));
        let queue = w
            .daemon
            .cutex(w.sid(0), "cutex/userInput/queue/list", json!({}))
            .unwrap();
        assert_eq!(queue["paused"], false);
        w.wait_state("classic-after-recovery", "waiting{hostBusy}", T);
    } else if reply["disposition"] == "held" {
        assert_eq!(reply["heldBy"], "hostBusy", "{reply}");
        w.wait_state("classic-after-recovery", "held{hostBusy}", T);
    } else {
        assert_eq!(reply["disposition"], "started", "{reply}");
        assert!(w.wait(T, |trace| trace.entries.iter().any(|event| {
            let p = &event.payload["params"];
            event.source == "session"
                && event.payload["method"] == "cutex/userInput/submitted"
                && p["managementRequestId"] == blocked["requestId"]
                && p["clientUserMessageId"] == "classic-after-recovery"
                && p["appServerAccepted"] == true
        })));
    }
    settled(&w, 0, "classic-after-recovery");
    assert_eq!(w.daemon.management_pid(), Some(pid));
    assert_eq!(sent(&w, 0), [id, "classic-after-recovery"]);
}

fn block_settlement(w: &World) {
    inject(
        w,
        "CREATE TRIGGER block_settlement BEFORE UPDATE OF state ON owner_ingress
        WHEN OLD.state='dispatching' AND OLD.client_user_message_id='stuck'
        BEGIN SELECT RAISE(ABORT,'test: cannot settle claim'); END;",
    );
}

#[test]
fn one_broken_claim_at_start_cannot_disable_recovery_of_another_session() {
    let mut w = World::start(
        "ingress-repair-isolation",
        WorldSpec::new(&[Kind::Codex, Kind::Codex])
            .script(0, auto(300))
            .script(1, auto(300)),
    );
    block_claims(&w);
    for (index, id) in [(0, "stuck"), (1, "healthy")] {
        w.submit(index, id, "auto", json!({"ingress":true}))
            .unwrap();
    }
    w.daemon.stop_management();
    unblock(&w);
    inject(
        &w,
        "UPDATE owner_ingress SET state='dispatching' WHERE state='received'",
    );
    block_settlement(&w);
    w.daemon.start();
    w.daemon.wait_connected(w.sid(1), T);
    settled(&w, 1, "healthy");
    assert_eq!(row(&w, 0, "stuck").unwrap()["state"], "dispatching");
    assert!(sent(&w, 0).is_empty());
    inject(&w, "DROP TRIGGER block_settlement");
    settled(&w, 0, "stuck");
    assert_eq!(sent(&w, 0), ["stuck"]);
    assert_eq!(sent(&w, 1), ["healthy"]);
}

#[test]
fn post_send_settlement_failure_recovers_from_delivery_without_resending() {
    let w = world("ingress-stuck");
    block_settlement(&w);
    w.submit(0, "stuck", "auto", json!({"ingress":true}))
        .unwrap();
    settled(&w, 0, "stuck");
    w.daemon.wait_active_turn(w.sid(0), false, T);
    // Both initial and fallback updates encounter the same trigger. The
    // observed failure is the barrier, not merely the native call starting.
    let log = w.daemon.home.root.join("logs/management.log");
    let until = Instant::now() + T;
    while !std::fs::read_to_string(&log)
        .unwrap()
        .contains("test: cannot settle claim")
    {
        assert!(Instant::now() < until, "no failed settlement observed");
        std::thread::sleep(Duration::from_millis(50));
    }
    w.submit(0, "behind", "queue", json!({"ingress":true}))
        .unwrap();
    assert_eq!(row(&w, 0, "stuck").unwrap()["state"], "dispatching");
    assert_eq!(row(&w, 0, "behind").unwrap()["state"], "received");
    assert_eq!(sent(&w, 0), ["stuck"]);
    inject(&w, "DROP TRIGGER block_settlement");
    handed_off(&w, 0, "stuck");
    settled(&w, 0, "behind");
    assert_eq!(sent(&w, 0), ["stuck", "behind"]);
}

#[test]
fn manifest_registers_the_owner_ingress_database_and_table() {
    use cutex::store::manifest::{owned_by, Canonical};
    let registered = owned_by("src/management/v2/owner_ingress.rs").any(|spec| {
        matches!(
            spec.canonical,
            Canonical::Sqlite {
                file: "runtime/management-v2/owner-ingress.sqlite3",
                tables
            } if tables.contains(&"owner_ingress")
        )
    });
    assert!(registered, "missing owner ingress store registration");
}

#[test]
fn rollback_preflight_refuses_unresolved_ingress_and_leaves_it_unchanged() {
    let mut w = world("ingress-rollback-preflight");
    block_claims(&w);
    let id = "before-downgrade";
    w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    w.daemon.stop_management();
    unblock(&w);
    // No C-010 evidence exists here. Even uncertain must block rollback.
    for state in [
        "received",
        "dispatching",
        "uncertain",
        "handedOff",
        "failed",
    ] {
        assert_eq!(
            db(&w, INGRESS, OpenFlags::SQLITE_OPEN_READ_WRITE)
                .execute(
                    "UPDATE owner_ingress SET state=?1 WHERE client_user_message_id=?2",
                    [state, id]
                )
                .unwrap(),
            1
        );
        assert_rollback(&w, id, matches!(state, "handedOff" | "failed"));
    }
    assert!(sent(&w, 0).is_empty());
}

fn assert_rollback(w: &World, id: &str, allowed: bool) {
    use cutex::upgrade::older_stores;
    let home = &w.daemon.home.config_dir;
    let state = row(w, 0, id).unwrap()["state"].clone();
    let before = row(w, 0, id).unwrap();
    // r301 reads the other stores as-is. Its export short-circuits
    // after preflight_rollback, the guard also used by the host runner.
    // Checking only preflight would miss a bypass on that path.
    for (entry, result) in [
        ("preflight", older_stores::preflight(home, "r301")),
        (
            "export",
            older_stores::export_hot_stores(home, "r301", true).map(drop),
        ),
    ] {
        if allowed {
            result.unwrap();
        } else {
            let error = result.expect_err(&format!("{entry} allowed rollback with {state} input"));
            assert!(
                format!("{error:#}").to_lowercase().contains("owner"),
                "{entry}/{state}: {error:#}"
            );
        }
        assert_eq!(row(w, 0, id).unwrap(), before);
    }
}

// Keep the contended lock through the HTTP reply AND a separate DB read.
// A watchdog releases even for a regression that waits indefinitely.
fn receive_under_lock(w: &World, guard: impl Send + 'static) {
    let (release, wait) = std::sync::mpsc::channel();
    let watchdog = std::thread::spawn(move || {
        let on_time = wait.recv_timeout(Duration::from_secs(3)).is_ok();
        drop(guard);
        on_time
    });
    let id = "under-lock";
    let body = json!({"requestId":"locked-submit","method":SUBMIT,"params":params(id)});
    let start = Instant::now();
    let (status, reply) = post(w, &body);
    let elapsed = start.elapsed();
    // Exercise the logical duplicate path as well as HTTP request replay.
    let mut duplicate = body.clone();
    duplicate["requestId"] = json!("locked-duplicate");
    let again = Instant::now();
    let (duplicate_status, repeated) = post(w, &duplicate);
    let repeat_elapsed = again.elapsed();
    let stored = row(w, 0, id);
    let _ = release.send(());
    assert!(
        watchdog.join().unwrap(),
        "HTTP or persistent read waited for lock release ({elapsed:?})"
    );
    assert!(
        elapsed <= Duration::from_millis(100),
        "receipt took {elapsed:?}"
    );
    assert_eq!(status, 200, "{reply}");
    assert_eq!(duplicate_status, 200, "{repeated}");
    assert!(
        repeat_elapsed <= Duration::from_millis(100),
        "duplicate receipt took {repeat_elapsed:?}"
    );
    let result = &reply["cutex"]["result"];
    assert_eq!(&repeated["cutex"]["result"], result);
    no_delivery(result);
    assert_eq!(result["disposition"], "received");
    assert_eq!(result["durable"], true);
    let stored = stored.unwrap();
    assert_eq!(stored["state"], "received");
    assert_eq!(stored["sequence"], result["sequence"]);
    assert_eq!(w.input_record(0, id)["state"], "received");
    assert!(sent(w, 0).is_empty());
    unblock(w);
    settled(w, 0, id);
    assert_eq!(sent(w, 0), [id]);
}

#[test]
fn receipt_does_not_wait_for_ledger_writer() {
    let w = world("ingress-ledger-lock");
    block_claims(&w);
    w.daemon
        .cutex(w.sid(0), "cutex/input/get", json!({"inputIds":["warm"]}))
        .unwrap();
    let writer = db(
        &w,
        "input-ledger.sqlite3",
        OpenFlags::SQLITE_OPEN_READ_WRITE,
    );
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    receive_under_lock(&w, writer);
}

#[test]
fn receipt_does_not_wait_for_disposition_sidecar() {
    let w = world("ingress-disposal-lock");
    block_claims(&w);
    let ledger = w.daemon.home.ledger_file();
    // Ensure the sidecar is meaningful. A missing disposition DB permits
    // the check to short-circuit without ever encountering the lock.
    cutex::management::v2::input_disposal::request_at(
        &ledger,
        w.sid(0),
        "different-id",
        chrono::Utc::now(),
    )
    .unwrap();
    assert!(ledger
        .with_file_name("input-dispositions.sqlite3")
        .is_file());
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(ledger.with_file_name("input-dispositions.lock"))
        .unwrap();
    fs2::FileExt::lock_exclusive(&lock).unwrap();
    receive_under_lock(&w, lock);
}

#[test]
fn bound_offline_session_keeps_automatic_start_and_one_queued_delivery() {
    for new_client in [false, true] {
        let w = World::start(
            if new_client {
                "ingress-offline-new"
            } else {
                "ingress-offline-r328"
            },
            WorldSpec::new(&[Kind::Codex])
                .offline(0)
                .script(0, auto(300)),
        );
        // As in S13, let the seeded endpoint accept the reconnect, with
        // initialize delayed. Refusing it during start could launch a runtime.
        assert!(!w.daemon.connected(w.sid(0)));
        w.fake(0).script(|s| {
            s.refuse_connections = false;
            s.initialize_delay = Duration::from_secs(12);
        });
        let id = "offline-owner";
        let reply = w
            .submit(0, id, "auto", desktop_options(new_client))
            .unwrap();
        no_delivery(&reply);
        let stored = row(&w, 0, id).unwrap();
        assert_eq!(stored["params"]["startIfOffline"], true);
        if new_client {
            assert_eq!(reply["disposition"], "received", "{reply}");
            assert_eq!(reply["durable"], true);
            assert_eq!(reply["inputId"], id);
            assert_eq!(reply["sequence"], stored["sequence"]);
        } else {
            assert_eq!(reply["disposition"], "held", "{reply}");
            assert_eq!(reply["heldBy"], "ownerIngress");
            assert!(reply.get("sequence").is_none());
        }
        let accepted = handed_off(&w, 0, id);
        assert_eq!(accepted["outcome"]["disposition"], "queued", "{accepted}");
        w.wait_state(id, "waiting{agentOffline}", T);
        let queue = w.recorder.read_queue_list(&w.daemon, w.sid(0)).unwrap();
        let items = queue["items"].as_array().unwrap();
        assert_eq!(items.len(), 1, "{queue}");
        assert_eq!(items[0]["clientUserMessageId"], id);
        assert!(items[0]["queueId"].is_string(), "{queue}");
        assert!(sent(&w, 0).is_empty());
        w.daemon.wait_connected(w.sid(0), Duration::from_secs(60));
        w.fake(0).script(|s| s.initialize_delay = Duration::ZERO);
        settled(&w, 0, id);
        assert_eq!(handed_off(&w, 0, id)["sequence"], stored["sequence"]);
        assert_eq!(sent(&w, 0), [id]);
    }
}

#[test]
fn a_bus_wake_cannot_pass_an_undispatched_owner_receipt() {
    let w = World::start(
        "ingress-wake",
        WorldSpec::new(&[Kind::Codex, Kind::Codex, Kind::Codex])
            .bus()
            .script(0, auto(300))
            .script(2, auto(300)),
    );
    block_claims(&w);
    let id = "owner-first";
    w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    assert!(w.bus_send(1, 0, "wake behind owner", &[]).status.success());
    let wake = super::wait_kind(&w, 0, "agentMessage", 1, T).remove(0);
    // A second recipient proves the bus is delivering while the first is
    // idle with a receipt, not just while waiting for the bus to start.
    assert!(w.bus_send(1, 2, "independent wake", &[]).status.success());
    let other = super::wait_kind(&w, 2, "agentMessage", 1, T).remove(0);
    settled(&w, 2, &other);
    assert_eq!(row(&w, 0, id).unwrap()["state"], "received");
    assert!(w.fake(0).calls_of("thread/externalInput/submit").is_empty());
    assert!(w.fake(0).inbox().is_empty());
    assert!(sent(&w, 0).is_empty());
    unblock(&w);
    settled(&w, 0, id);
    settled(&w, 0, &wake);
    let calls = w.fake(0).calls();
    let owner = calls
        .iter()
        .position(|c| c.method == "turn/start" && c.params["clientUserMessageId"] == id)
        .unwrap();
    let external = calls
        .iter()
        .position(|c| c.method == "thread/externalInput/submit")
        .unwrap();
    assert!(owner < external);
    assert_eq!(sent(&w, 0), [id]);
}

#[test]
fn migration_started_after_receipt_prevents_dispatch_until_release() {
    let w = world("ingress-move-after");
    block_claims(&w);
    let id = "moving-after";
    let result = w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    let set_hold = migration_hold(&w);
    set_hold(true);
    unblock(&w);
    // Require evidence that the worker actually encountered the migration
    // before clearing it. Some paths transfer to the existing held queue.
    let until = Instant::now() + T;
    loop {
        let stored = row(&w, 0, id).unwrap();
        assert!(
            sent(&w, 0).is_empty(),
            "native IO during migration: {stored}"
        );
        let outcome = &stored["outcome"];
        if (stored["state"] == "received"
            && outcome["lastCode"] == "workspace_migration_in_progress")
            || (stored["state"] == "handedOff" && outcome["disposition"] == "held")
        {
            break;
        }
        assert!(Instant::now() < until, "no migration hold: {stored}");
        std::thread::sleep(Duration::from_millis(50));
    }
    set_hold(false);
    settled(&w, 0, id);
    assert_eq!(row(&w, 0, id).unwrap()["sequence"], result["sequence"]);
    assert_eq!(sent(&w, 0), [id]);
}

// Both desktops negotiate allowHeld and set startIfOffline on ledger
// submits. The extended client opts in on all supported shapes.
pub(super) fn desktop_options(new_client: bool) -> Value {
    let mut flags = json!({"allowHeld":true,"startIfOffline":true});
    if new_client {
        flags["ingress"] = json!(true);
    }
    flags
}

// Do not release the native RPC until every later submit has its durable
// receipt. The earlier 200 ms blocked-read window now bounds the reply.
fn receipt_under_held_lane(
    w: &World,
    id: &str,
    strategy: &str,
    image: Option<&std::path::Path>,
    new_client: bool,
) -> i64 {
    let mut input = params(id);
    let object = input.as_object_mut().unwrap();
    object.remove("ingress");
    object.extend(desktop_options(new_client).as_object().unwrap().clone());
    input["strategy"] = json!(strategy);
    if let Some(path) = image {
        input["input"]
            .as_array_mut()
            .unwrap()
            .push(json!({"type":"localImage","path":path}));
    }
    let body = json!({"requestId":uuid::Uuid::new_v4().to_string(),"method":SUBMIT,"params":input});
    validate_cutex_request(&body).unwrap();
    let socket = daemon::send_http_request(
        w.daemon.port,
        &w.daemon.token,
        "POST",
        &format!("/v2/sessions/{}/cutex/requests", w.sid(0)),
        &[],
        Some(&body),
    )
    .unwrap();
    socket
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    let (status, response) = daemon::http_response(socket).unwrap();
    assert_eq!(status, 200, "{id}: {response}");
    validate_cutex_response(&response).unwrap();
    let result = &response["cutex"]["result"];
    no_delivery(result);
    assert_eq!(result["clientUserMessageId"], id);
    let stored = row(w, 0, id).unwrap();
    assert_eq!(stored["state"], "received");
    assert_eq!(stored["request"], body["requestId"]);
    let wire = &body["params"];
    let bytes = serde_json::to_vec(&wire["input"]).unwrap();
    assert_eq!(stored["sha"], format!("{:x}", Sha256::digest(bytes)));
    let mut expected = wire.clone();
    // Presentation flags choose the HTTP envelope only.
    for flag in ["ingress", "allowHeld"] {
        expected.as_object_mut().unwrap().remove(flag);
    }
    if let Some(path) = image {
        // The receipt hashes the original intent. Dispatch uses a frozen
        // session-owned copy, including any dimensions read during staging.
        let frozen = &stored["params"]["input"][1];
        let pinned = std::path::Path::new(frozen["path"].as_str().unwrap());
        assert_ne!(pinned, path);
        assert_eq!(frozen["type"], "localImage");
        assert_eq!(std::fs::read(pinned).unwrap(), std::fs::read(path).unwrap());
        expected["input"][1] = frozen.clone();
    }
    assert_eq!(stored["params"], expected);
    if new_client {
        assert_eq!(result["disposition"], "received");
        assert_eq!(result["inputId"], id);
        assert_eq!(result["sequence"], stored["sequence"]);
    } else {
        assert_eq!(result["disposition"], "held");
        assert_eq!(result["heldBy"], "ownerIngress");
    }
    assert_eq!(post(w, &body), (200, response.clone()));
    let mut duplicate = body.clone();
    duplicate["requestId"] = json!(uuid::Uuid::new_v4().to_string());
    let (status, replay) = post(w, &duplicate);
    assert_eq!(status, 200, "{replay}");
    assert_eq!(&replay["cutex"]["result"], result);
    assert_eq!(row(w, 0, id).unwrap(), stored);
    assert_eq!(w.input_record(0, id)["inputId"], id);
    stored["sequence"].as_i64().unwrap()
}

fn ordered_mixed_submits(new_client: bool, all_shapes: bool) {
    let name = if all_shapes {
        "ingress-mixed-all"
    } else if new_client {
        "ingress-mixed-new"
    } else {
        "ingress-mixed-r328"
    };
    let mut home = daemon::PrivateHome::create(name);
    home.workspace = home.root.join("shared-workspace");
    std::fs::create_dir_all(&home.workspace).unwrap();
    super::admission_fixture::seed(&home);
    let w = World::start_in(name, WorldSpec::new(&[Kind::Codex]), home);
    let _readers = super::admission_fixture::ready_readers(&w);
    // Auto images normally queue behind the active turn. Opt in to
    // same-turn steering so the native write order is observable.
    let (status, body) = w
        .daemon
        .http(
            "PATCH",
            "/v2/settings",
            Some(&json!({"imageInput":{"busyBehavior":"steer"}})),
        )
        .unwrap();
    assert_eq!(status, 200, "{body}");
    let tmp = w.daemon.home.root.join("tmp");
    std::fs::create_dir_all(&tmp).unwrap();
    let path = tmp.join("pixel.gif");
    // A single inline fixture, no network or attachment store dependencies.
    std::fs::write(&path,b"GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff,\x00\x00\x00\x00\x01\x00\x01\x00\x00\x02\x02D\x01\x00;").unwrap();
    let release = w.fake(0).hold_next_start_reply();
    w.submit(0, "lane-holder", "auto", desktop_options(new_client))
        .unwrap();
    w.fake(0).wait_call("turn/start", 1, T);
    let original = w.fake(0).turns()[0]["id"].clone();
    assert!(original.is_string());
    let text = w
        .submit(0, "text", "auto", desktop_options(new_client))
        .unwrap();
    no_delivery(&text);
    if new_client {
        assert_eq!(text["disposition"], "received");
        assert_eq!(text["durable"], true);
    } else {
        assert_eq!(text["disposition"], "held");
        assert_eq!(text["heldBy"], "ownerIngress");
    }
    let attachment = receipt_under_held_lane(&w, "attachment", "auto", Some(&path), all_shapes);
    let interrupt = receipt_under_held_lane(&w, "interrupt", "interrupt", None, all_shapes);
    assert!(row(&w, 0, "text").unwrap()["sequence"].as_i64().unwrap() < attachment);
    assert!(attachment < interrupt);
    assert_eq!(row(&w, 0, "lane-holder").unwrap()["state"], "dispatching");
    assert_eq!(row(&w, 0, "text").unwrap()["state"], "received");
    assert_eq!(sent(&w, 0), ["lane-holder"]);
    assert!(w.fake(0).calls_of("turn/interrupt").is_empty());
    release.send(()).unwrap();
    for (sequence, id) in [(attachment, "attachment"), (interrupt, "interrupt")] {
        assert_eq!(handed_off(&w, 0, id)["sequence"], sequence);
    }
    handed_off(&w, 0, "text");
    w.fake(0).wait_call("turn/start", 2, T);
    let calls = w.fake(0).calls();
    let writes: Vec<_> = calls
        .iter()
        .filter(|call| {
            matches!(
                call.method.as_str(),
                "turn/start" | "turn/steer" | "turn/interrupt"
            )
        })
        .collect();
    assert_eq!(
        writes
            .iter()
            .map(|call| call.method.as_str())
            .collect::<Vec<_>>(),
        [
            "turn/start",
            "turn/steer",
            "turn/steer",
            "turn/interrupt",
            "turn/start"
        ]
    );
    assert_eq!(writes[2].params["input"][1]["type"], "localImage");
    let delivered = writes[2].params["input"][1]["path"].as_str().unwrap();
    assert_eq!(
        std::fs::read(delivered).unwrap(),
        std::fs::read(&path).unwrap()
    );
    assert_eq!(writes[3].params["turnId"], original);
    let turns = w.fake(0).turns();
    assert_eq!(turns[0]["status"], "interrupted");
    assert_eq!(turns.len(), 2);
    assert_ne!(turns[1]["id"], original);
    w.fake(0).complete("completed");
    for id in ["text", "attachment", "interrupt"] {
        settled(&w, 0, id);
    }
    assert_eq!(
        sent(&w, 0),
        ["lane-holder", "text", "attachment", "interrupt"]
    );
    assert_eq!(w.fake(0).calls_of("turn/interrupt").len(), 1);
}

#[test]
fn r328_attachment_and_interrupt_wait_behind_received_text() {
    ordered_mixed_submits(false, false);
}

#[test]
fn new_desktop_attachment_and_interrupt_wait_behind_received_text() {
    ordered_mixed_submits(true, false);
}

#[test]
fn all_shapes_receipts_precede_attachment_and_interrupt_delivery() {
    ordered_mixed_submits(true, true);
}

fn wait_timeout_event(w: &World, id: &str, reason: &str) {
    assert!(
        w.wait(T, |trace| trace.entries.iter().any(|entry| {
            let p = &entry.payload["params"];
            entry.source == "session"
                && entry.payload["method"] == "cutex/userInput/failed"
                && p["clientUserMessageId"] == id
                && p["stage"] == "admission"
                && p["error"]["code"] == "admission_timeout"
                && p["error"]["retryable"] == true
                && p["error"]["details"]["reason"] == reason
        })),
        "missing admission timeout for {id}/{reason}"
    );
}

#[test]
fn ledger_off_same_id_after_host_busy_expiry_is_a_new_delivery() {
    let mut w = super::admission_fixture::world(
        "ingress-held-timeout",
        WorldSpec::new(&[Kind::Codex])
            .ledger(false)
            .script(0, auto(300)),
    );
    assert!(!has_feature(&w, "input-ledger-v1"));
    let blocked = super::admission_fixture::defer(&w);
    let id = "held-then-retried";
    let first = w.submit(0, id, "auto", json!({"allowHeld":true})).unwrap();
    assert_eq!(first["heldBy"], "ownerIngress");
    let before = handed_off(&w, 0, id);
    assert_eq!(before["outcome"]["disposition"], "held");
    assert_eq!(before["outcome"]["heldBy"], "hostBusy");
    let duplicate = w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    assert_eq!(duplicate["sequence"], before["sequence"]);
    assert_eq!(row(&w, 0, id).unwrap(), before);
    assert!(sent(&w, 0).is_empty());

    // Age the real held input, not the ingress row. Its in-process cache
    // is discarded on restart. Restore the snapshot only with the worker
    // stopped, so it cannot race the deadline change.
    w.daemon.stop_management();
    blocked.restore();
    let path = w
        .daemon
        .home
        .config_dir
        .join("runtime/management-v2/owner-held-inputs.json");
    let mut held: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let items = held["inputs"].as_array_mut().unwrap();
    assert_eq!(items.len(), 1);
    let item = &mut items[0];
    assert_eq!(item["clientUserMessageId"], id);
    assert_eq!(item["cutexSessionId"], w.sid(0));
    assert_eq!(item["managementRequestId"], before["request"]);
    assert_eq!(item["heldBy"], "hostBusy");
    let now = chrono::Utc::now();
    item["heldSince"] = json!((now - chrono::Duration::seconds(90)).to_rfc3339());
    item["deadline"] = json!((now - chrono::Duration::seconds(30)).to_rfc3339());
    std::fs::write(&path, serde_json::to_vec(&held).unwrap()).unwrap();
    w.daemon.start();
    w.daemon.wait_connected(w.sid(0), T);
    wait_timeout_event(&w, id, "hostBusy");
    assert!(sent(&w, 0).is_empty());
    block_claims(&w);
    let retry = w.submit(0, id, "auto", json!({"allowHeld":true})).unwrap();
    assert_eq!(retry["disposition"], "held");
    assert_eq!(retry["heldBy"], "ownerIngress");
    let after = row(&w, 0, id).unwrap();
    assert_eq!(after["state"], "received");
    assert!(after["sequence"].as_i64().unwrap() > before["sequence"].as_i64().unwrap());
    assert_ne!(after["request"], before["request"]);
    assert_eq!(after["sha"], before["sha"]);
    assert!(after["outcome"].is_null());
    unblock(&w);
    handed_off(&w, 0, id);
    w.fake(0).wait_call("turn/start", 1, T);
    w.daemon.wait_active_turn(w.sid(0), false, T);
    let replay = w.submit(0, id, "auto", json!({"ingress":true})).unwrap();
    assert_eq!(replay["sequence"], after["sequence"]);
    w.submit(0, "after-retry", "queue", json!({"ingress":true}))
        .unwrap();
    w.fake(0).wait_call("turn/start", 2, T);
    assert_eq!(sent(&w, 0), [id, "after-retry"]);
}

// Before the parking intent commits, recovery must still park both messages.
// After it commits, a missing queue row cannot prove that no handoff occurred.
#[derive(Clone, Copy, PartialEq, Debug)]
enum ParkFault { None, BeforeIntent, QueueWrite }

fn desktop_stop(new_client: bool, fault: ParkFault) {
    let mut w = world(&format!("ingress-desktop-stop-{new_client}-{fault:?}"));
    let turn = w.fake(0).begin_turn();
    w.daemon.wait_active_turn(w.sid(0), true, T);
    if fault == ParkFault::BeforeIntent {
        block_claims(&w);
    } else {
        // Ordinary claims and Stop both enter dispatching. Only Stop persists
        // a parking intent, which must reach the queue fault below.
        inject(&w, "CREATE TRIGGER block_claim BEFORE UPDATE OF state ON owner_ingress
            WHEN NEW.state='dispatching' AND json_extract(NEW.outcome,'$.parking') IS NOT 'stop'
            BEGIN SELECT RAISE(ABORT, 'test: before claim'); END;");
    }
    let ids = ["desktop-before-stop-a", "desktop-before-stop-b"];
    for (id, strategy) in ids.into_iter().zip(["auto", "queue"]) {
        let receipt = w
            .submit(0, id, strategy, desktop_options(new_client))
            .unwrap();
        no_delivery(&receipt);
        assert_eq!(
            receipt["disposition"],
            if new_client { "received" } else { "held" }
        );
        let before = row(&w, 0, id).unwrap();
        assert_eq!(before["state"], "received");
        assert_eq!(before["params"]["startIfOffline"], true);
    }
    if fault == ParkFault::QueueWrite {
        w.recorder.read_queue_list(&w.daemon, w.sid(0)).unwrap();
        db(&w, SOURCE, OpenFlags::SQLITE_OPEN_READ_WRITE)
            .execute_batch(
                "CREATE TRIGGER block_park BEFORE INSERT ON owner_inputs
             WHEN NEW.client_id LIKE 'desktop-before-stop-%'
             BEGIN SELECT RAISE(ABORT, 'test: cannot park owner message'); END;",
            )
            .unwrap();
    }
    w.stop_owner(0);
    let interrupts = w.fake(0).calls_of("turn/interrupt");
    assert_eq!(interrupts.len(), 1);
    assert_eq!(interrupts[0].params["turnId"], turn);
    assert_eq!(w.fake(0).turns()[0]["status"], "interrupted");
    assert!(sent(&w, 0).is_empty());
    if fault != ParkFault::None {
        let queue_fault = fault == ParkFault::QueueWrite;
        let first = row(&w, 0, ids[0]).unwrap();
        if queue_fault {
            assert_eq!(first["state"], "dispatching");
            assert_eq!(first["outcome"]["parking"], "stop");
        } else {
            assert_eq!(first["state"], "received");
        }
        assert_eq!(row(&w, 0, ids[1]).unwrap()["state"], "received");
        let log = std::fs::read_to_string(w.daemon.home.root.join("logs/management.log")).unwrap();
        let marker = if queue_fault { "test: cannot park owner message" } else { "test: before claim" };
        assert!(log.contains("parking at stop") && log.contains(marker), "{log}");
        w.daemon.stop_management();
        if queue_fault {
            db(&w, SOURCE, OpenFlags::SQLITE_OPEN_READ_WRITE)
                .execute_batch("DROP TRIGGER block_park")
                .unwrap();
        }
        unblock(&w);
        w.daemon.start();
        w.daemon.wait_connected(w.sid(0), T);
    } else {
        // Both rows must have been parked by the Stop itself.
        for id in ids {
            assert_eq!(row(&w, 0, id).unwrap()["state"], "handedOff");
        }
        unblock(&w);
    }
    let expected = if fault == ParkFault::QueueWrite {
        let first = wait_state("uncertain", || row(&w, 0, ids[0]).unwrap());
        assert_eq!(first["outcome"]["reason"], "interruptedStopParking");
        let record = wait_state("uncertain", || w.input_record(0, ids[0]));
        assert_eq!(record["actions"], json!(["dismiss"]));
        &ids[1..]
    } else {
        &ids[..]
    };
    for &id in expected {
        assert_eq!(handed_off(&w, 0, id)["outcome"]["parked"], "stop");
        let record = wait_state("waiting", || w.input_record(0, id));
        assert_eq!(record["reason"], "stopHold", "{record}");
        assert_eq!(record["surface"], "nextUp", "{record}");
    }
    let queue = w.recorder.read_queue_list(&w.daemon, w.sid(0)).unwrap();
    assert_eq!(queue["paused"], true, "{queue}");
    assert_eq!(
        queue["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["clientUserMessageId"].as_str().unwrap())
            .collect::<Vec<_>>(),
        expected
    );
    assert!(sent(&w, 0).is_empty());
    w.resume_owner(0);
    for &id in expected {
        settled(&w, 0, id);
    }
    assert_eq!(sent(&w, 0), expected);
    assert_eq!(w.fake(0).calls_of("turn/interrupt").len(), 1);
}

#[test]
fn desktop_receipts_park_on_stop_before_resume() {
    for new_client in [false, true] {
        desktop_stop(new_client, ParkFault::None);
    }
}

#[test]
fn desktop_stop_interrupts_despite_park_failure_and_recovers_on_restart() {
    for new_client in [false, true] {
        desktop_stop(new_client, ParkFault::QueueWrite);
    }
}

#[test]
fn desktop_stop_before_parking_intent_recovers_both_messages() {
    for new_client in [false, true] {
        desktop_stop(new_client, ParkFault::BeforeIntent);
    }
}

#[test]
fn unreadable_disposition_store_defers_without_discarding_owner_input() {
    let w = world("ingress-disposition-fault");
    block_claims(&w);
    let id = "no-disposition";
    let first = w.submit(0, id, "auto", desktop_options(true)).unwrap();
    assert_eq!(first["disposition"], "received");
    cutex::management::v2::input_disposal::request_at(
        &w.daemon.home.ledger_file(),
        w.sid(0),
        "unrelated",
        chrono::Utc::now(),
    )
    .unwrap();
    // configure() rejects an unsupported schema on every open, before it
    // can decide whether the owner disposed of this particular input.
    let sidecar = db(
        &w,
        "input-dispositions.sqlite3",
        OpenFlags::SQLITE_OPEN_READ_WRITE,
    );
    let version: i64 = sidecar
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    sidecar.pragma_update(None, "user_version", 999).unwrap();
    unblock(&w);
    assert!(
        w.wait(T, |_| {
            let r = row(&w, 0, id).unwrap();
            assert_ne!(r["state"], "failed", "{r}");
            r["state"] == "received" && r["outcome"]["lastCode"] == "disposition_unavailable"
        }),
        "no retryable disposition failure recorded"
    );
    assert!(sent(&w, 0).is_empty());
    sidecar
        .pragma_update(None, "user_version", version)
        .unwrap();
    drop(sidecar);
    let delivered = handed_off(&w, 0, id);
    assert_eq!(delivered["sequence"], first["sequence"]);
    settled(&w, 0, id);
    let replay = w.submit(0, id, "auto", desktop_options(false)).unwrap();
    assert_eq!(replay["heldBy"], "ownerIngress");
    assert_eq!(row(&w, 0, id).unwrap(), delivered);
    assert_eq!(sent(&w, 0), [id]);
}

#[test]
fn stop_during_ingress_read_failure_preserves_cutoff_and_interrupts_once() {
    let w = world("ingress-stop-unreadable");
    let turn = w.fake(0).begin_turn();
    w.daemon.wait_active_turn(w.sid(0), true, T);
    let pid = w.daemon.management_pid().unwrap();
    block_claims(&w);
    let ids = ["older-r328", "older-new"];
    for (id, new_client) in ids.into_iter().zip([false, true]) {
        let reply = w
            .submit(0, id, "auto", desktop_options(new_client))
            .unwrap();
        no_delivery(&reply);
        assert_eq!(row(&w, 0, id).unwrap()["state"], "received");
    }
    let received: String = db(&w, INGRESS, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .query_row(
            "SELECT MAX(received_at) FROM owner_ingress WHERE session=?1",
            [w.sid(0)],
            |r| r.get(0),
        )
        .unwrap();
    let received = chrono::DateTime::parse_from_rfc3339(&received).unwrap();
    // The service and its cached SQLite connection stay up. Only lookups
    // against owner_ingress fail. Do not hide the queue or the stop marker.
    inject(
        &w,
        "ALTER TABLE owner_ingress RENAME TO inaccessible_at_stop",
    );
    w.stop_owner(0);
    let log = std::fs::read_to_string(w.daemon.home.root.join("logs/management.log")).unwrap();
    assert!(log.contains("store unreadable at stop (counted as pending)"));
    let stopped = w.recorder.read_queue_list(&w.daemon, w.sid(0)).unwrap();
    assert_eq!(stopped["paused"], true, "{stopped}");
    assert_eq!(stopped["pause"]["reason"], "interrupted");
    assert_eq!(stopped["asksPaused"]["stopHold"], true);
    assert_eq!(stopped["items"], json!([]));
    for cutoff in [
        &stopped["pause"]["pausedAt"],
        &stopped["asksPaused"]["since"],
    ] {
        assert!(
            chrono::DateTime::parse_from_rfc3339(cutoff.as_str().unwrap()).unwrap() >= received
        );
    }
    let interrupts = w.fake(0).calls_of("turn/interrupt");
    assert_eq!(interrupts.len(), 1);
    assert_eq!(interrupts[0].params["turnId"], turn);
    assert_eq!(w.fake(0).turns()[0]["status"], "interrupted");
    assert!(sent(&w, 0).is_empty());
    inject(
        &w,
        "ALTER TABLE inaccessible_at_stop RENAME TO owner_ingress",
    );
    for id in ids {
        assert_eq!(row(&w, 0, id).unwrap()["state"], "received");
    }
    unblock(&w);
    for id in ids {
        assert_eq!(handed_off(&w, 0, id)["outcome"]["parked"], "stop");
        assert_eq!(
            wait_state("waiting", || w.input_record(0, id))["reason"],
            "stopHold"
        );
    }
    let parked = w.recorder.read_queue_list(&w.daemon, w.sid(0)).unwrap();
    assert_eq!(parked["paused"], true);
    assert_eq!(parked["pause"]["pausedAt"], stopped["pause"]["pausedAt"]);
    assert_eq!(
        parked["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["clientUserMessageId"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ids
    );
    assert!(sent(&w, 0).is_empty());
    w.resume_owner(0);
    for id in ids {
        settled(&w, 0, id);
    }
    assert_eq!(sent(&w, 0), ids);
    assert_eq!(w.fake(0).calls_of("turn/interrupt").len(), 1);
    assert_eq!(w.daemon.management_pid(), Some(pid));
}

#[test]
fn maintenance_evidence_follows_the_exact_receipt_through_management_http() {
    const PAUSE: &str = "cutex/agent/pause";
    const RESUME: &str = "cutex/agent/resume";
    let w = world("maintenance-evidence");
    assert!(has_feature(&w, "agent-pause-evidence-v1"));
    let sid = w.sid(0);
    let call = |method, params| w.daemon.cutex(sid, method, params).unwrap();
    let read = || {
        let session = w.daemon.session(sid);
        assert_eq!(session["pauseReasonsAvailable"], true, "{session}");
        session["pauseReasons"]
            .as_array()
            .unwrap()
            .iter()
            .find(|reason| reason["kind"] == "maintenance")
            .cloned()
    };
    let owner = call(PAUSE, json!({}));
    let id = uuid::Uuid::new_v4().to_string();
    let kit = call(
        PAUSE,
        json!({
            "reason":"maintenance", "operationId":id, "operationPid":std::process::id()
        }),
    );
    let reason = read().unwrap();
    assert_eq!(reason["pauseId"], format!("maintenance:{id}"));
    assert_eq!(reason["maintenanceActive"], true);
    assert_eq!(kit["agentPause"]["pauseId"], reason["pauseId"]);
    assert_eq!(
        w.daemon.session(sid)["agentPause"]["pauseId"],
        owner["agentPause"]["pauseId"]
    );
    let receipt = json!({
        "requestedAt": reason["requestedAt"], "pauseId": reason["pauseId"], "by":"owner"
    });
    let close = json!({
        "reason":"maintenance", "operationId":id, "expectedPause":receipt, "maintenanceActive":false
    });
    assert_eq!(call(PAUSE, close.clone())["changed"], true);
    assert_eq!(read().unwrap()["maintenanceActive"], false);
    assert_eq!(call(RESUME, json!({}))["changed"], true);
    assert_eq!(read().unwrap()["pauseId"], reason["pauseId"]);
    assert_eq!(
        call(RESUME, json!({"expectedPause":receipt}))["changed"],
        true
    );
    assert!(w.daemon.cutex(sid, PAUSE, close).is_err());
    assert!(read().is_none());
}

#[test]
fn maintenance_evidence_recovery_keeps_the_original_receipt_after_driver_exit() {
    const PAUSE: &str = "cutex/agent/pause";
    const RESUME: &str = "cutex/agent/resume";
    let mut w = world("maintenance-recovery");
    let sid = w.sid(0).to_owned();
    let read = |w: &World| {
        let session = w.daemon.session(&sid);
        assert_eq!(session["pauseReasonsAvailable"], true, "{session}");
        session["pauseReasons"]
            .as_array()
            .unwrap()
            .iter()
            .find(|reason| reason["kind"] == "maintenance")
            .cloned()
    };
    // The predecessor created this pause without activity evidence.
    let legacy = w
        .daemon
        .cutex(&sid, PAUSE, json!({"reason":"maintenance"}))
        .unwrap();
    let reason = read(&w).unwrap();
    assert!(reason.get("maintenanceActive").is_none());
    assert_eq!(legacy["agentPause"]["pauseId"], reason["pauseId"]);
    let id = reason["pauseId"]
        .as_str()
        .unwrap()
        .strip_prefix("maintenance:")
        .unwrap();
    let receipt = json!({
        "requestedAt":reason["requestedAt"],"pauseId":reason["pauseId"],"by":"owner"
    });
    let driver = daemon::Sleeper::spawn();
    let register = |pid| {
        json!({
            "reason":"maintenance","operationId":id,"operationPid":pid,
            "maintenanceActive":true,"expectedPause":receipt
        })
    };
    w.daemon.cutex(&sid, PAUSE, register(driver.pid())).unwrap();
    assert_eq!(read(&w).unwrap()["maintenanceActive"], true);
    drop(driver);
    w.daemon.restart();
    w.daemon.wait_connected(&sid, T);
    let unknown = read(&w).unwrap();
    assert!(unknown.get("maintenanceActive").is_none());
    assert_eq!(unknown["pauseId"], reason["pauseId"]);
    let error = w
        .daemon
        .cutex(&sid, PAUSE, register(std::process::id()))
        .unwrap_err();
    assert_eq!(error["status"], 409, "{error}");
    assert_eq!(
        error["body"]["error"]["code"], "agent_pause_changed",
        "{error}"
    );
    assert!(read(&w).unwrap().get("maintenanceActive").is_none());
    // A replacement may still restore and conditionally release the old hold.
    w.daemon
        .cutex(&sid, RESUME, json!({"expectedPause":receipt}))
        .unwrap();
    assert!(read(&w).is_none());
}

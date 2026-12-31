//! Owner HTTP acceptance precedes routing. Keep receipt, dispatch and
//! native/ledger assertions separate so a held receipt cannot pass as delivery.
use super::{owner_ingress, Duration, Instant, World, T};
use rusqlite::{Connection, OpenFlags};
use serde_json::{json, Value};

#[track_caller]
pub(super) fn receipt(reply: &Value, id: &str) {
    assert_eq!(reply["clientUserMessageId"], id, "{reply}");
    assert_eq!(reply["disposition"], "held", "{reply}");
    assert_eq!(reply["heldBy"], "ownerIngress", "{reply}");
    assert_eq!(reply["appServerAccepted"], false, "{reply}");
    for key in ["nativeRequestId", "turnId", "queue"] {
        assert_eq!(reply.get(key), Some(&Value::Null), "{reply}");
    }
    for key in ["input", "sequence", "durable", "inputId"] {
        assert!(reply.get(key).is_none(), "{reply}");
    }
    let time =
        |key: &str| chrono::DateTime::parse_from_rfc3339(reply[key].as_str().unwrap()).unwrap();
    assert_eq!(
        time("heldUntil") - time("heldSince"),
        chrono::Duration::seconds(60)
    );
}

#[track_caller]
pub(super) fn dispatched(w: &World, id: &str, disposition: &str) -> Value {
    let row = owner_ingress::handed_off(w, 0, id);
    assert_eq!(row["outcome"]["disposition"], disposition, "{id}: {row}");
    row["outcome"].clone()
}

fn ingress_db(w: &World) -> Connection {
    let path = w
        .daemon
        .home
        .config_dir
        .join("runtime/management-v2/owner-ingress.sqlite3");
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

// Just after turn/completed the runtime hint can still name the old turn.
// Select the exact expected projection from the durable intake snapshot,
// independently of the state changes under test.
pub(super) fn running_at_receipt(w: &World, id: &str) -> bool {
    ingress_db(w)
        .query_row(
            "SELECT turn_running FROM owner_ingress WHERE session=? AND client_user_message_id=? AND legacy_held=1",
            [w.sid(0), id],
            |r| r.get(0),
        )
        .unwrap()
}

// Draft interrupts use ordinary submit identities. Only standalone commands
// have an interruptRequestId for input/get.
pub(super) fn draft_outcome(w: &World, id: &str, supported: bool) -> Value {
    if supported {
        return owner_ingress::handed_off(w, 0, id)["outcome"].clone();
    }
    let db = ingress_db(w);
    let until = Instant::now() + T;
    loop {
        let (state, outcome): (String, Option<String>) = db.query_row(
            "SELECT state,outcome FROM owner_ingress WHERE session=? AND client_user_message_id=?",
            [w.sid(0), id], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        if state == "failed" {
            let result: Value = serde_json::from_str(&outcome.unwrap()).unwrap();
            assert_eq!(result["outcomeUnknown"], false, "{result}");
            return result;
        }
        assert!(
            matches!(state.as_str(), "received" | "dispatching") && Instant::now() < until,
            "{id}: expected failed, got {state} {outcome:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

pub(super) fn interrupt(w: &World, params: Value, terminal: &str) -> Value {
    let request = uuid::Uuid::new_v4().to_string();
    let body = json!({"requestId":request,"method":"cutex/input/interruptSend","params":params});
    let (status, reply) = owner_ingress::post_interrupt_receipt(w, &body);
    assert_eq!(status, 200, "{reply}");
    let command = &reply["cutex"]["result"];
    assert_eq!(command["requestId"], request);
    assert_eq!(command["disposition"], "received");
    assert_eq!(command["durable"], true);
    assert_eq!(command["appServerAccepted"], false);
    assert!(command["sequence"].as_u64().is_some_and(|n| n > 0));
    let until = Instant::now() + T;
    loop {
        let record = w
            .daemon
            .cutex(
                w.sid(0),
                "cutex/input/get",
                json!({"interruptRequestId":request}),
            )
            .unwrap();
        assert_eq!(record["requestId"], request);
        assert_eq!(record["sequence"], command["sequence"]);
        if record["state"] == terminal {
            if terminal == "failed" {
                assert_eq!(record["outcome"]["outcomeUnknown"], false, "{record}");
            }
            return record["outcome"].clone();
        }
        assert!(
            matches!(record["state"].as_str(), Some("received" | "dispatching"))
                && record["outcome"].is_null()
                && Instant::now() < until,
            "expected {terminal}, got {record}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

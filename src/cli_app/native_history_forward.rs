//! Admission for heavy external history reads on one managed Native connection.

use cutex::app_server::client::{
    AppServerClientError, AppServerConnectionIdentity, AppServerHandle,
};
use cutex::app_server::protocol::error_response_message;
use cutex::management::v2::history::HISTORY_READ_BUSY_CODE;
use serde_json::Value;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

const MAX_READS: usize = 2;
const MAX_WAITERS: usize = 4;
const LATE_REPLY_GRACE: Duration = Duration::from_secs(5 * 60);

type Response = Result<Value, AppServerClientError>;

struct Follower {
    id: Value,
    reply: SyncSender<Response>,
}

struct Flight {
    connection: AppServerConnectionIdentity,
    activity: u64,
    id: Value,
    request: Value,
    followers: Mutex<Option<Vec<Follower>>>,
}

impl Flight {
    fn finish(&self, result: &Response) {
        let followers = self
            .followers
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take();
        for follower in followers.into_iter().flatten() {
            let mut response = result.clone();
            if let Ok(raw) = &mut response {
                raw["id"] = follower.id;
            }
            let _ = follower.reply.try_send(response);
        }
    }
}

#[derive(Default)]
struct Reads(Mutex<Vec<Weak<Flight>>>);

enum Admission {
    Lead(Arc<Flight>),
    Follow(Receiver<Response>),
    Busy,
}

impl Reads {
    fn admit(
        &self,
        handle: &AppServerHandle,
        id: Value,
        request: Value,
    ) -> Result<Admission, AppServerClientError> {
        let connection = handle.connection_identity();
        let mut reads = self.0.lock().unwrap_or_else(|err| err.into_inner());
        reads.retain(|entry| entry.strong_count() > 0);
        let active: Vec<_> = reads
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|flight| flight.connection == connection)
            .collect();
        for flight in &active {
            let followers = flight
                .followers
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if flight.id == id
                || followers
                    .as_ref()
                    .is_some_and(|rows| rows.iter().any(|row| row.id == id))
            {
                return Err(AppServerClientError::RequestIdInUse(format!(
                    "app-server request id {id} is already pending"
                )));
            }
        }
        for flight in active.iter().filter(|flight| flight.request == request) {
            let mut followers = flight
                .followers
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if flight.activity != handle.history_activity() {
                continue;
            }
            if let Some(followers) = followers.as_mut() {
                if followers.len() >= MAX_WAITERS {
                    return Ok(Admission::Busy);
                }
                let (reply, receiver) = mpsc::sync_channel(1);
                followers.push(Follower { id, reply });
                return Ok(Admission::Follow(receiver));
            }
        }
        if active.len() >= MAX_READS {
            return Ok(Admission::Busy);
        }
        let flight = Arc::new(Flight {
            connection,
            activity: handle.history_activity(),
            id,
            request,
            followers: Mutex::new(Some(Vec::new())),
        });
        reads.push(Arc::downgrade(&flight));
        Ok(Admission::Lead(flight))
    }
}

fn heavy_history_read(message: &Value) -> bool {
    let params = &message["params"];
    match message["method"].as_str() {
        Some("thread/read") => params["includeTurns"] == true,
        Some("thread/items/list") => {
            !cutex::management::v2::input_ledger_settle::is_internal_settlement_items_read()
        }
        Some("thread/turns/list") => {
            !(matches!(params["itemsView"].as_str(), Some("summary" | "notLoaded"))
                && params["limit"]
                    .as_u64()
                    .is_some_and(|limit| (1..=5).contains(&limit)))
        }
        _ => false,
    }
}

pub(super) fn forward(handle: &AppServerHandle, message: Value) -> Response {
    static READS: std::sync::LazyLock<Reads> = std::sync::LazyLock::new(Reads::default);
    forward_with(&READS, handle, message, LATE_REPLY_GRACE)
}

fn forward_with(
    reads: &Reads,
    handle: &AppServerHandle,
    mut message: Value,
    grace: Duration,
) -> Response {
    if !heavy_history_read(&message) {
        return handle.request_raw_message(message);
    }
    // Include optional fields as well as params in the identity. Ignore only
    // the transport correlation id, which each caller retains in its reply.
    let id = message
        .as_object_mut()
        .and_then(|object| object.remove("id"))
        .ok_or_else(|| AppServerClientError::Protocol("missing history request id".into()))?;
    match reads.admit(handle, id.clone(), message.clone())? {
        Admission::Busy => Ok(error_response_message(
            id,
            HISTORY_READ_BUSY_CODE,
            "native history reads are busy",
            None,
        )),
        Admission::Follow(receiver) => {
            receiver
                .recv_timeout(handle.request_timeout())
                .map_err(|error| match error {
                    mpsc::RecvTimeoutError::Timeout => AppServerClientError::Timeout {
                        method: message["method"].as_str().unwrap_or_default().to_owned(),
                    },
                    mpsc::RecvTimeoutError::Disconnected => {
                        AppServerClientError::Disconnected("native history reader ended".into())
                    }
                })?
        }
        Admission::Lead(flight) => {
            message["id"] = id;
            // The transport holds the second reference only until the real
            // reply, disconnect, or its late-response deadline.
            let pending = flight.clone();
            let result = handle.request_raw_message_with_late_observer(
                message,
                grace,
                Box::new(move |_| drop(pending)),
            );
            flight.finish(&result);
            result
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cutex::app_server::client::{AppServerClient, AppServerClientOptions, AppServerEndpoint};
    use cutex::app_server::turn_stall::{self, Outcome};
    use serde_json::json;
    use std::net::{TcpListener, TcpStream};
    use std::thread;
    use std::time::Instant;
    use tungstenite::{Message, WebSocket};

    fn read(socket: &mut WebSocket<TcpStream>) -> Value {
        let Message::Text(text) = socket.read().unwrap() else {
            panic!("expected JSON")
        };
        serde_json::from_str(text.as_ref()).unwrap()
    }

    fn reply(socket: &mut WebSocket<TcpStream>, request: &Value, result: Value) {
        socket
            .send(Message::Text(
                json!({"id": request["id"], "result": result})
                    .to_string()
                    .into(),
            ))
            .unwrap();
    }

    fn peer(
        timeout: Duration,
        serve: impl FnOnce(WebSocket<TcpStream>) + Send + 'static,
    ) -> (AppServerClient, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = AppServerEndpoint::LoopbackWebSocket {
            url: format!("ws://{}/", listener.local_addr().unwrap()),
            bearer_token: None,
        };
        let (initialized, ready) = mpsc::sync_channel(1);
        let peer = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(8)))
                .unwrap();
            let mut socket = tungstenite::accept(stream).unwrap();
            let request = read(&mut socket);
            assert_eq!(request["method"], "initialize");
            reply(&mut socket, &request, json!({}));
            assert_eq!(read(&mut socket)["method"], "initialized");
            initialized.send(()).unwrap();
            serve(socket);
        });
        let mut options = AppServerClientOptions::new(endpoint);
        options.request_timeout = timeout;
        let client = AppServerClient::connect(options).unwrap();
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        (client, peer)
    }

    fn page(id: i64, cursor: &str) -> Value {
        json!({"id":id, "method":"thread/turns/list",
            "params":{"threadId":"thread", "itemsView":"full", "cursor":cursor, "limit":20}})
    }

    #[test]
    fn external_history_pressure_leaves_stop_send_flush_and_stall_probes_open() {
        use cutex::management::server::ManagementNativeForwardError;
        use cutex::management::v2::input_ledger::{InputKind, InputState};
        use cutex::management::v2::input_ledger_settle::{self as settle, Occasion};

        let (ready, saturated) = mpsc::sync_channel(1);
        let (client, peer) = peer(Duration::from_secs(5), move |mut socket| {
            let pages = [read(&mut socket), read(&mut socket)];
            ready.send(()).unwrap();
            for control in ["turn/interrupt", "turn/steer", "turn/start"] {
                let lookup = read(&mut socket);
                assert_eq!(lookup["method"], "thread/turns/list");
                assert_eq!(lookup["params"]["limit"], 1);
                let rows = if control == "turn/start" {
                    json!([])
                } else {
                    json!([{"id":"running", "status":"inProgress"}])
                };
                reply(&mut socket, &lookup, json!({"data": rows}));
                let request = read(&mut socket);
                assert_eq!(request["method"], control);
                reply(&mut socket, &request, json!({"ok":true}));
            }
            let status = read(&mut socket);
            assert_eq!(status["method"], "thread/read");
            reply(
                &mut socket,
                &status,
                json!({"thread":{"status":{"type":"idle"}}}),
            );
            let lookup = read(&mut socket);
            assert_eq!(lookup["params"]["limit"], 5);
            reply(
                &mut socket,
                &lookup,
                json!({"data":[{"id":"ended","status":"failed","error":{"message":"fixture failure"}}]}),
            );
            let settlement = read(&mut socket);
            assert_eq!(settlement["method"], "thread/items/list");
            assert_eq!(settlement["params"]["limit"], 200);
            reply(
                &mut socket,
                &settlement,
                json!({
                    "data":[{"item":{"id":"proved-item","type":"userMessage","clientUserMessageId":"owner-input"}}]
                }),
            );
            let light = read(&mut socket);
            assert_eq!(light["id"], "light-external");
            reply(&mut socket, &light, json!({"data":[]}));
            for page in pages {
                reply(&mut socket, &page, json!({"original":page["id"]}));
            }
            let _ = socket.read();
        });
        let reads = Arc::new(Reads::default());
        let handle = client.handle();
        let spawn = |id, cursor: &'static str| {
            let reads = reads.clone();
            let handle = handle.clone();
            thread::spawn(move || forward_with(&reads, &handle, page(id, cursor), LATE_REPLY_GRACE))
        };
        let first = spawn(100, "first");
        let second = spawn(101, "older");
        saturated.recv_timeout(Duration::from_secs(5)).unwrap();
        let refused =
            forward_with(&reads, &handle, page(102, "another"), LATE_REPLY_GRACE).unwrap();
        assert_eq!(refused["error"]["code"], HISTORY_READ_BUSY_CODE);
        let follower = spawn(103, "first");
        let wait_until = Instant::now() + Duration::from_secs(2);
        loop {
            let joined = reads
                .0
                .lock()
                .unwrap()
                .iter()
                .filter_map(Weak::upgrade)
                .any(|flight| {
                    flight
                        .followers
                        .lock()
                        .unwrap()
                        .as_ref()
                        .is_some_and(|rows| rows.iter().any(|row| row.id == 103))
                });
            if joined {
                break;
            }
            assert!(Instant::now() < wait_until, "duplicate page did not join");
            thread::yield_now();
        }
        for method in ["turn/interrupt", "turn/steer", "turn/start"] {
            let active =
                super::super::active_turn::active_turn_id_with("thread", |method, params| {
                    handle.request(method, params)
                })
                .unwrap();
            assert_eq!(
                active.as_deref(),
                (method != "turn/start").then_some("running")
            );
            assert_eq!(
                handle
                    .request(method, json!({"threadId":"thread","turnId": active}))
                    .unwrap()["ok"],
                true
            );
        }
        let observed = turn_stall::read(
            &mut |method, params| {
                handle
                    .request(method, params)
                    .map_err(|error| error.to_string())
            },
            "thread",
            "ended",
        );
        let Outcome::Ended(turn) = observed else {
            panic!("expected ended turn")
        };
        assert_eq!(turn["status"], "failed");
        assert_eq!(turn["error"]["message"], "fixture failure");
        let params =
            json!({"threadId":"thread","turnId":"ended","limit":200,"sortDirection":"asc"});
        let receipt = settle::forward_live_settlement_request(
            "thread/items/list",
            params.clone(),
            |message| {
                forward_with(&reads, &handle, message, LATE_REPLY_GRACE)
                    .map_err(|error| ManagementNativeForwardError::BeforeForward(error.to_string()))
            },
        )
        .unwrap();
        let (evidence, item) = settle::parse_turn_items_bound(&receipt, "owner-input");
        let settled = settle::bind_checked(
            settle::settle_next(InputKind::Owner, Occasion::TurnFailed, &evidence),
            item,
        )
        .expect("owner input settles despite both occupied external slots");
        assert_eq!(settled.state, InputState::InContext);
        let external = forward_with(
            &reads,
            &handle,
            json!({
                "id":"external-items", "method":"thread/items/list","params":params
            }),
            LATE_REPLY_GRACE,
        )
        .unwrap();
        assert_eq!(external["error"]["code"], HISTORY_READ_BUSY_CODE);
        let light = forward_with(
            &reads,
            &handle,
            json!({"id":"light-external", "method":"thread/turns/list",
            "params":{"limit":5,"itemsView":"notLoaded","threadId":"thread"}}),
            LATE_REPLY_GRACE,
        )
        .unwrap();
        assert_eq!(light["result"]["data"], json!([]));
        assert_eq!(first.join().unwrap().unwrap()["result"]["original"], 100);
        assert_eq!(second.join().unwrap().unwrap()["result"]["original"], 101);
        let shared = follower.join().unwrap().unwrap();
        assert_eq!(shared["id"], 103);
        assert_eq!(shared["result"]["original"], 100);
        drop(client);
        peer.join().unwrap();
    }

    #[test]
    fn later_history_page_does_not_join_across_owner_send_or_notification() {
        for notify_from_native in [false, true] {
            let (seen, first_sent) = mpsc::sync_channel(1);
            let (client, peer) = peer(Duration::from_secs(5), move |mut socket| {
                let leader = read(&mut socket);
                assert_eq!(leader["id"], 100);
                seen.send(()).unwrap();
                if notify_from_native {
                    socket
                        .send(Message::Text(
                            json!({"method":"item/completed","params":{
                                "threadId":"thread", "turnId":"t", "item":{"id":"new-item"}
                            }})
                            .to_string()
                            .into(),
                        ))
                        .unwrap();
                } else {
                    let write = read(&mut socket);
                    assert_eq!(write["method"], "turn/start");
                    assert_eq!(write["params"]["threadId"], "thread");
                    reply(&mut socket, &write, json!({"turn":{"id":"t"}}));
                }
                let later = read(&mut socket);
                assert_eq!(later["id"], 101, "the later page must reach Native");
                reply(&mut socket, &later, json!({"view":"after"}));
                reply(&mut socket, &leader, json!({"view":"before"}));
                let _ = socket.read();
            });
            let reads = Arc::new(Reads::default());
            let handle = client.handle();
            let cloned = handle.clone();
            let leader_reads = reads.clone();
            let leader = thread::spawn(move || {
                forward_with(&leader_reads, &cloned, page(100, "same"), LATE_REPLY_GRACE)
            });
            first_sent.recv_timeout(Duration::from_secs(2)).unwrap();
            if notify_from_native {
                assert!(client
                    .recv_event_timeout(Duration::from_secs(2))
                    .unwrap()
                    .is_some());
            } else {
                handle
                    .request("turn/start", json!({"threadId":"thread","input":[]}))
                    .unwrap();
            }
            let later = forward_with(&reads, &handle, page(101, "same"), LATE_REPLY_GRACE).unwrap();
            assert_eq!(later["result"]["view"], "after");
            assert_eq!(leader.join().unwrap().unwrap()["result"]["view"], "before");
            drop(client);
            peer.join().unwrap();
        }
    }

    #[test]
    fn timed_out_external_history_slot_releases_after_grace() {
        let (client, peer) = peer(Duration::from_millis(400), |mut socket| {
            assert_eq!(read(&mut socket)["id"], 100);
            assert_eq!(read(&mut socket)["id"], 101);
            let _ = socket.read();
        });
        let reads = Reads::default();
        let handle = client.handle();
        for id in [100, 101] {
            assert!(matches!(
                forward_with(
                    &reads,
                    &handle,
                    page(id, &id.to_string()),
                    Duration::from_secs(1)
                ),
                Err(AppServerClientError::Timeout { .. })
            ));
        }
        let busy =
            forward_with(&reads, &handle, page(102, "third"), Duration::from_secs(1)).unwrap();
        assert_eq!(busy["error"]["code"], HISTORY_READ_BUSY_CODE);
        let deadline = Instant::now() + Duration::from_secs(3);
        while reads
            .0
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry.strong_count() > 0)
        {
            assert!(Instant::now() < deadline, "timed-out history was retained");
            thread::sleep(Duration::from_millis(10));
        }
        drop(client);
        peer.join().unwrap();
    }
}

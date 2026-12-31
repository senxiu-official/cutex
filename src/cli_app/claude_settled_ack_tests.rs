#[test]
fn settled_ack_allows_successor_and_propagates_bus_failure() {
    use cutex::management::v2::session_coordination::OperationLane;
    for ok in [true, false] {
        let lane = OperationLane::new();
        let reservation = lane.try_lock().unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let bus = cutex::agent_bus::client::AgentBusHttpClient::new(
            format!("http://{}", listener.local_addr().unwrap()),
            None,
        );
        std::thread::scope(|scope| {
            let next = &lane;
            let peer = scope.spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                    .unwrap();
                let request = cutex::http::server::read_simple_http_request(&mut stream).unwrap();
                assert_eq!(request.path, "/api/messages/ack");
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                assert_eq!(
                    body,
                    serde_json::json!({"agentId":"runtime","messageIds":["settled"]})
                );
                // A successor on another thread can enter before ACK returns.
                let successor = next.try_lock().expect("ACK held the session input lane");
                drop(successor);
                cutex::http::server::write_json_response(
                    &mut stream,
                    200,
                    "OK",
                    &serde_json::json!({"ok":ok, "acked":usize::from(ok)}),
                )
                .unwrap();
            });
            let result =
                ack_settled_message(Some(reservation), &bus, "runtime", &"settled".to_owned());
            peer.join().unwrap();
            if ok {
                result.unwrap();
            } else {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("rejected message acknowledgement"));
            }
        });
        assert!(lane.try_lock().is_ok());
    }
}

use super::*;
use crate::browser_relay::{agent_api, results};
use crate::management::v2::request_idempotency::{BeginRequest, RequestIdempotencyRepository};

fn body(reply: &Value) -> Value {
    serde_json::from_str(reply["content"][0]["text"].as_str().unwrap()).unwrap()
}

fn snapshot(kind: &str, nodes: Value) -> Value {
    json!({"kind":kind,"pageGeneration":1,"snapshotId":1,"url":"http://localhost/","nodes":nodes,"truncated":false})
}

#[test]
fn browser_evidence_negotiates_without_changing_commands_or_legacy_receipts() {
    for (host, desktop) in [(false, false), (false, true), (true, false), (true, true)] {
        // The simulated desktop sends keys only if it implements the feature
        // and the host advertises it. The old host path uses the old projection.
        let desktop_flags = if desktop {
            vec![ACTION_EVIDENCE_V1.into()]
        } else {
            Vec::new()
        };
        let f = Fixture::with_capabilities(desktop_flags);
        let operation = json!({"kind":"tab.act","action":{"kind":"scroll","direction":"down"}});
        f.relay
            .enqueue(f.admission("action", operation.clone()))
            .unwrap();
        let frame = f.dispatch();
        assert_eq!(frame["operation"], operation);
        let mut response =
            json!({"kind":"tab.act","pageGeneration":1,"scroll":{"dx":0,"dy":0,"atEdge":true}});
        if host && desktop {
            response["evidence"] = json!({"observed":true});
        }
        if host {
            f.relay
                .accept_result(
                    &f.binding(),
                    "action",
                    f.result(&frame, "succeeded", Some(response.clone())),
                )
                .unwrap();
            assert_eq!(
                body(&f.relay.receipt("action").unwrap().content.unwrap().value),
                response
            );
        } else {
            assert_eq!(
                body(
                    &results::project(response.clone(), "tab.act")
                        .unwrap()
                        .content
                ),
                response
            );
        }
    }

    let f = Fixture::new();
    f.relay
        .enqueue(f.admission("read", json!({"kind":"tab.snapshot"})))
        .unwrap();
    let frame = f.dispatch();
    let injected = snapshot(
        "tab.snapshot",
        json!([{"ref":"r","role":"checkbox","name":"","checked":false}]),
    );
    f.relay
        .accept_result(
            &f.binding(),
            "read",
            f.result(&frame, "succeeded", Some(injected)),
        )
        .unwrap();
    assert_eq!(
        f.relay.receipt("read").unwrap().code.unwrap().code,
        "invalid_result"
    );
}

#[test]
fn browser_evidence_preserves_node_states_and_rejects_invalid_values() {
    let nodes = json!([
        {"ref":"r1","role":"checkbox","name":"","checked":false,"disabled":false,"editable":false},
        {"ref":"r2","role":"checkbox","name":"","checked":"mixed","selected":false,"expanded":false,"level":64},
        {"ref":"r3","role":"textbox","name":"Password","editable":true},
        {"ref":"r4","role":"textbox","name":"One-time code","editable":true},
        {"ref":"r5","role":"textbox","name":"Empty","value":"","editable":true}
    ]);
    for kind in ["tab.snapshot", "tab.find"] {
        let valid = snapshot(kind, nodes.clone());
        let out = results::project_negotiated(valid.clone(), kind, false, true).unwrap();
        assert_eq!(body(&out.content), valid);
        for (key, value) in [
            ("checked", json!("false")),
            ("checked", Value::Null),
            ("disabled", json!(0)),
            ("editable", json!("true")),
            ("selected", json!(1)),
            ("expanded", Value::Null),
            ("level", json!(0)),
            ("level", json!(65)),
            ("level", json!(1.5)),
            ("unknown", json!(true)),
        ] {
            let mut invalid = valid.clone();
            invalid["nodes"][0][key] = value;
            assert!(
                results::project_negotiated(invalid, kind, false, true).is_err(),
                "{key}"
            );
        }
    }

    for evidence in [
        json!({"downAck":true,"upAck":true,"before":true,"after":true,"changed":false,"verified":true}),
        json!({"before":[],"after":["甲","乙"],"verified":true}),
        json!({"before":"","after":"","verified":false,"changed":false,"observed":true}),
        json!({"after":"界".repeat(512)}),
        json!({"after":["🦊".repeat(512)]}),
        json!({"redacted":true,"verified":false}),
        json!({"downAck":true}),
        json!({"upAck":true,"trustedEvent":true}),
        json!({"upAck":true,"navigation":"committed"}),
    ] {
        let valid = json!({"kind":"tab.act","pageGeneration":1,"evidence":evidence});
        let out = results::project_negotiated(valid.clone(), "tab.act", false, true).unwrap();
        assert_eq!(body(&out.content), valid);
    }
    for evidence in [
        Value::Null,
        json!({"upAck":false}),
        json!({"observed":null}),
        json!({"changed":0}),
        json!({"after":"界".repeat(513)}),
        json!({"after":["a".repeat(513)]}),
        json!({"after":["🦊".repeat(512),"x"]}),
        json!({"after":vec![""; 101]}),
        json!({"after":[false]}),
        json!({"after":null}),
        json!({"raw":"private"}),
        json!({"navigation":"subframe"}),
        json!({"redacted":false}),
        json!({"redacted":true,"changed":false}),
        json!({"redacted":true,"before":false}),
        json!({"redacted":true,"after":[]}),
    ] {
        assert!(
            results::project_negotiated(
                json!({"kind":"tab.act","pageGeneration":1,"evidence":evidence}),
                "tab.act",
                false,
                true
            )
            .is_err(),
            "{evidence}"
        );
    }
}

#[test]
fn browser_evidence_batch_checks_all_steps_and_stays_inside_result_budget() {
    let expensive = vec!["\u{0000}".repeat(512); 4];
    let step = json!({"status":"done","value":"\\".repeat(512),
        "evidence":{"before":expensive,"after":expensive,"verified":false}});
    let nodes = (0..50).map(|i| json!({"ref":format!("r{i}"),"role":"checkbox","name":"\\".repeat(600),"checked":false}))
        .collect::<Vec<_>>();
    let response = json!({"kind":"tab.actBatch","steps":vec![step; 20],"snapshot":snapshot("tab.snapshot", json!(nodes))});
    let out = results::project_negotiated(response, "tab.actBatch", false, true).unwrap();
    assert!(crate::agent_bus::mcp_browser::validate_result(out.content.clone()).is_ok());
    let report = body(&out.content);
    assert_eq!(report["steps"].as_array().unwrap().len(), 20);
    assert_eq!(report["steps"][0]["evidence"], json!({"verified":false}));
    assert_eq!(report["snapshot"]["truncated"], true);
    assert_eq!(
        report["snapshot"]["nodes"].as_array().unwrap().len(),
        out.refs.len()
    );
    for invalid in [
        json!([{"status":"done","value":"synthetic-secret","evidence":{"redacted":true}}]),
        json!([{"status":"failed","code":"outcome_unknown"},{"status":"not_run","evidence":{"observed":true}}]),
        json!([{"status":"failed","code":"outcome_unknown"},{"status":"done"}]),
    ] {
        assert!(
            results::project_negotiated(
                json!({"kind":"tab.actBatch","steps":invalid}),
                "tab.actBatch",
                false,
                true
            )
            .is_err()
        );
    }
}

#[test]
fn browser_evidence_error_needs_both_flags_and_unknown_writes_cannot_repeat() {
    for (caps, allowed) in [
        (vec![], false),
        (vec![ACTION_EVIDENCE_V1], false),
        (vec![ERROR_DETAIL_V1], false),
        (vec![ACTION_EVIDENCE_V1, ERROR_DETAIL_V1], true),
    ] {
        let f = Fixture::with_capabilities(caps.into_iter().map(str::to_owned).collect());
        let root = std::env::temp_dir().join(format!("action-evidence-{}", uuid::Uuid::new_v4()));
        let repo = RequestIdempotencyRepository::open(&root, "fixture".into()).unwrap();
        let prefix = format!("browser:{}:", "a".repeat(64));
        let scope = format!("{prefix}session:{}:d", "b".repeat(64));
        let operation = json!({"kind":"tab.act","action":{"kind":"scroll","direction":"down"}});
        let mut admission = f.admission("unknown", operation.clone());
        let BeginRequest::Forward(claim) = repo
            .begin_for_method("browser/write", &scope, "unknown", &operation)
            .unwrap()
        else {
            panic!("expected fresh browser write")
        };
        admission.claim = Some(claim);
        f.relay.enqueue(admission).unwrap();
        let frame = f.dispatch();
        let mut result = f.result(&frame, "outcome_unknown", None);
        result.error = Some(DeviceError {
            code: "outcome_unknown".into(),
            detail: Some(json!({
                "stage":"await_input","evidence":{"downAck":true,"before":"synthetic-visible","verified":false}
            })),
        });
        f.relay
            .accept_result(&f.binding(), "unknown", result)
            .unwrap();
        let receipt = f.relay.receipt("unknown").unwrap();
        assert_eq!(receipt.status, Status::OutcomeUnknown);
        assert!(receipt.dispatched);
        let status = f.relay.metadata("unknown").unwrap();
        assert_eq!(status["requestId"], "unknown");
        if allowed {
            assert_eq!(
                receipt.detail.as_ref().unwrap()["evidence"]["before"],
                "synthetic-visible"
            );
            assert_eq!(status["evidence"], json!({"downAck":true,"verified":false}));
        } else {
            assert!(receipt.detail.is_none());
            assert!(status.get("evidence").is_none());
        }
        agent_api::settle_receipt(&repo, &receipt).unwrap();
        let record = &repo.browser_lookup(&prefix, "unknown").unwrap()[0];
        assert_eq!(record.state, "outcome_unknown");
        let stored = record
            .metadata
            .as_ref()
            .map(Value::to_string)
            .unwrap_or_default();
        assert!(!stored.contains("synthetic-visible") && !stored.contains("evidence"));
        let another_agent = format!("browser:{}:", "c".repeat(64));
        assert!(
            repo.browser_lookup(&another_agent, "unknown")
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            repo.begin(&scope, "unknown", &operation).unwrap(),
            BeginRequest::OutcomeUnknown
        );
        let late = f.result(
            &frame,
            "succeeded",
            Some(json!({"kind":"tab.act","pageGeneration":1,"evidence":{"upAck":true}})),
        );
        assert!(
            f.relay
                .accept_result(&f.binding(), "unknown", late)
                .unwrap()
        );
        assert!(f.stream.receiver.try_recv().is_err());
        {
            let mut state = f.relay.state.lock().unwrap();
            let next = Instant::now() + Duration::from_secs(1);
            sweep_commands(&mut state, next, Duration::from_millis(1), usize::MAX);
        }
        assert!(
            f.relay
                .metadata("unknown")
                .unwrap()
                .get("evidence")
                .is_none()
        );
        assert!(
            f.relay
                .receipt("unknown")
                .unwrap()
                .detail
                .is_none_or(|detail| detail.get("evidence").is_none())
        );
        drop(repo);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn browser_evidence_partial_batch_retains_only_observed_steps_and_clears_stale_refs() {
    let f = Fixture::with_capabilities(vec![ACTION_BATCH_V1.into(), ACTION_EVIDENCE_V1.into()]);
    let operation = json!({"kind":"tab.actBatch","actions":[
        {"kind":"check","ref":"r1"},{"kind":"fill","ref":"r1","text":"fixture"},{"kind":"click","ref":"r1"}
    ]});
    {
        let mut state = f.relay.state.lock().unwrap();
        let lease = state.leases.get_mut(&f.lease).unwrap();
        lease.page_generation = Some(1);
        lease.refs.insert("r1".into());
    }
    f.relay.enqueue(f.admission("batch", operation)).unwrap();
    let frame = f.dispatch();
    let steps = json!([
        {"status":"done","evidence":{"after":true,"verified":true}},
        {"status":"failed","code":"outcome_unknown","evidence":{"downAck":true,"navigation":"same_document"}},
        {"status":"not_run"}
    ]);
    let result = f.result(
        &frame,
        "succeeded",
        Some(json!({"kind":"tab.actBatch","steps":steps,
        "page":{"pageGeneration":1,"url":"http://localhost/"}})),
    );
    f.relay
        .accept_result(&f.binding(), "batch", result)
        .unwrap();
    let receipt = f.relay.receipt("batch").unwrap();
    assert_eq!(receipt.status, Status::OutcomeUnknown);
    let reply = receipt.content.unwrap();
    assert_eq!(reply.value["isError"], true);
    assert_eq!(body(&reply.value)["steps"], steps);
    assert!(
        f.relay.state.lock().unwrap().leases[&f.lease]
            .refs
            .is_empty()
    );
    f.relay.delivered("batch");
    let status = f.relay.metadata("batch").unwrap();
    assert_eq!(status["steps"][0]["evidence"], json!({"verified":true}));
    assert_eq!(status["steps"][2], json!({"status":"not_run"}));
    assert_eq!(status["status"], "outcome_unknown");
    state::revoke_lease(&mut f.relay.state.lock().unwrap(), &f.lease, "released");
    assert!(f.relay.metadata("batch").unwrap().get("steps").is_none());
}

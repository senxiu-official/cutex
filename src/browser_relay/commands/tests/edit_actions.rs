use super::*;
use crate::agent_bus::mcp_browser as mcp;
use crate::browser_relay::{agent_api, edit_actions::CAPABILITY, results, script};
use crate::management::v2::{
    request_idempotency::{BeginRequest, RequestIdempotencyRepository},
    schema_export,
};

fn press(key: &str) -> Value {
    json!({"kind":"press","key":key,"ref":"r2"})
}
fn double() -> Value {
    json!({"kind":"dblclick","ref":"r2"})
}
fn batch(last: Value) -> Value {
    json!([{"kind":"fill","ref":"r1","text":"private_fill"},last])
}
fn command(action: Value) -> AgentCommand {
    let mut arguments = json!({"guestId":"g","title":"Edit"});
    let field = if action.is_array() {
        "actions"
    } else {
        "action"
    };
    arguments[field] = action;
    AgentCommand {
        request_id: "edit".into(),
        tool: "browser_act".into(),
        arguments,
    }
}
fn fixture(caps: &[&str]) -> Fixture {
    let f = Fixture::with_capabilities(caps.iter().map(|s| s.to_string()).collect());
    {
        let mut state = f.relay.state.lock().unwrap();
        let lease = state.leases.get_mut(&f.lease).unwrap();
        lease.page_generation = Some(1);
        lease.refs.extend(["r1".to_string(), "r2".to_string()]);
    }
    f
}
fn plan(f: &Fixture, input: &AgentCommand) -> Result<Plan> {
    f.relay
        .plan(&f.admission("edit", json!({})).authority.agent, input)
}
fn admit(f: &Fixture, action: Value) {
    let plan = plan(f, &command(action)).unwrap();
    assert!(has_side_effects(&plan.operation));
    f.relay
        .enqueue(f.admission("edit", plan.operation))
        .unwrap();
}
fn body(value: &Value) -> Value {
    serde_json::from_str(value["content"][0]["text"].as_str().unwrap()).unwrap()
}

#[test]
fn browser_edit_actions_preserve_legacy_and_require_exact_negotiation() {
    for caps in [
        &[][..],
        &[ACTION_BATCH_V1],
        &["browser-edit-actions-v2", ACTION_BATCH_V1],
    ] {
        let f = fixture(caps);
        for key in [
            "Tab",
            "Backspace",
            "Escape",
            "ArrowDown",
            "ArrowUp",
            "ArrowRight",
            "ArrowLeft",
            "Shift+Enter",
            "Ctrl+Return",
            "Option+Cmd+Enter",
            "Super+Return",
            "Win+Enter",
            "OS+Return",
        ] {
            let old = plan(&f, &command(press(key))).unwrap();
            assert_eq!(old.operation, json!({"kind":"tab.act","action":press(key)}));
        }
        for action in [
            double(),
            press("a"),
            press("Ctrl+A"),
            press("Space"),
            batch(double()),
            batch(press("End")),
        ] {
            assert_eq!(
                plan(&f, &command(action)).err().unwrap().code,
                "unsupported_operation"
            );
        }
        assert!(f.relay.state.lock().unwrap().requests.is_empty());
        assert!(f.stream.receiver.try_recv().is_err());
    }
    let f = fixture(&[CAPABILITY]);
    assert_eq!(
        plan(&f, &command(batch(double()))).err().unwrap().code,
        "browser_action_batch_unavailable"
    );
    f.relay
        .state
        .lock()
        .unwrap()
        .devices
        .get_mut("d")
        .unwrap()
        .registration
        .executor = "extension".into();
    assert_eq!(
        plan(&f, &command(double())).err().unwrap().code,
        "unsupported_operation"
    );
    let f = fixture(&[CAPABILITY, ACTION_BATCH_V1]);
    let mut input = command(batch(double()));
    input.arguments["snapshot"] = json!(true);
    assert_eq!(
        plan(&f, &input).err().unwrap().code,
        "browser_batch_snapshot_unavailable"
    );
    assert!(f.stream.receiver.try_recv().is_err());
}

#[test]
fn browser_edit_actions_validate_the_entire_batch_before_any_fill() {
    let f = fixture(&[CAPABILITY, ACTION_BATCH_V1]);
    let valid = schema_export::validator("browser", "browser_actArguments").unwrap();
    for action in [
        double(),
        press("Space"),
        press("Ctrl+A"),
        press("Meta+A"),
        press("Home"),
        press("End"),
        press("Delete"),
        press("PageUp"),
        press("PageDown"),
        press("a"),
        press("Z"),
    ] {
        let input = command(batch(action.clone()));
        assert!(valid.is_valid(&input.arguments));
        assert!(mcp::validate_model_arguments("browser_act", &input.arguments).is_ok());
        let op = plan(&f, &input).unwrap().operation;
        assert_eq!(
            op,
            json!({"kind":"tab.actBatch","actions":input.arguments["actions"]})
        );
        let first = command(json!([action,{"kind":"fill","ref":"r1","text":"x"}]));
        let terminal = action == double() || action == press("Space");
        assert_eq!(first.validate().is_err(), terminal);
    }
    for invalid in [
        json!({"kind":"dblclick","ref":"r2","clickCount":2}),
        json!({"kind":"dblclick","ref":"r2","dialog":{}}),
        json!({"kind":"dblclick"}),
        json!({"kind":"dblclick","ref":"x".repeat(257)}),
        press("Ctrl+a"),
        press("Command+A"),
        press("Ctrl+V"),
        press("Space "),
        press(" "),
        press("Ä"),
        press("AA"),
        press("eNd"),
        press("Shift+A"),
        press("X\n"),
        press(&"q".repeat(65)),
    ] {
        for args in [command(invalid.clone()), command(batch(invalid.clone()))] {
            assert!(!valid.is_valid(&args.arguments), "{invalid}");
            assert!(mcp::validate_model_arguments("browser_act", &args.arguments).is_err());
            assert_eq!(plan(&f, &args).err().unwrap().code, "invalid_request");
        }
    }
    assert!(f.relay.state.lock().unwrap().requests.is_empty());
    assert!(f.stream.receiver.try_recv().is_err());
}

#[test]
fn browser_edit_actions_refuse_stale_refs_and_paused_or_revoked_tabs() {
    let f = fixture(&[CAPABILITY, ACTION_BATCH_V1, TAB_OBSERVATION_V1]);
    let mut stale = batch(double());
    stale[0]["ref"] = json!("expired");
    assert_eq!(plan(&f, &command(stale)).err().unwrap().code, "stale_ref");
    let mut other = f.admission("edit", json!({})).authority.agent;
    other.session = "cutex.other".into();
    assert!(f.relay.plan(&other, &command(double())).is_err());
    admit(&f, batch(double()));
    let marker = f.stream.receiver.recv().unwrap();
    let tab = serde_json::from_value(json!({"leaseId":f.lease,"title":"Form","pageGeneration":1,
        "loading":false,"controller":"owner","availability":"paused"}))
    .unwrap();
    f.relay
        .heartbeat_observation(
            &f.binding(),
            Duration::from_secs(30),
            false,
            Some(vec![tab]),
        )
        .unwrap();
    assert!(f
        .relay
        .prepare_frame(&f.binding(), &marker)
        .unwrap()
        .is_none());
    let denied = f.relay.receipt("edit").unwrap();
    assert!(!denied.dispatched);
    assert_eq!(denied.code.unwrap().code, "owner_paused");
    assert_eq!(
        plan(&f, &command(double())).err().unwrap().code,
        "owner_paused"
    );

    let f = fixture(&[CAPABILITY]);
    admit(&f, double());
    let marker = f.stream.receiver.recv().unwrap();
    f.relay
        .state
        .lock()
        .unwrap()
        .leases
        .get_mut(&f.lease)
        .unwrap()
        .refs
        .clear();
    assert!(f
        .relay
        .prepare_frame(&f.binding(), &marker)
        .unwrap()
        .is_none());
    assert_eq!(
        f.relay.receipt("edit").unwrap().code.unwrap().code,
        "stale_ref"
    );
    state::revoke_lease(
        &mut f.relay.state.lock().unwrap(),
        &f.lease,
        "lease_revoked",
    );
    assert!(plan(&f, &command(double())).is_err());
}

#[test]
fn browser_edit_actions_one_frame_navigation_and_single_owner_confirmation() {
    let f = fixture(&[CAPABILITY]);
    admit(&f, double());
    let frame = f.dispatch();
    assert_eq!(
        frame["operation"],
        json!({"kind":"tab.act","action":double()})
    );
    assert_eq!(frame["leaseId"], f.lease);
    let page = json!({"kind":"tab.act","pageGeneration":1,"navigation":"started","newTab":true});
    assert!(schema_export::validator("browser", "providerResult")
        .unwrap()
        .is_valid(&page));
    let reply = f.result(&frame, "succeeded", Some(page.clone()));
    f.relay.accept_result(&f.binding(), "edit", reply).unwrap();
    let receipt = f.relay.receipt("edit").unwrap();
    assert_eq!(receipt.status, Status::Succeeded);
    assert_eq!(body(&receipt.content.unwrap().value), page);
    assert!(f.relay.state.lock().unwrap().leases[&f.lease]
        .refs
        .is_empty());
    assert!(f.stream.receiver.try_recv().is_err());

    // The desktop knows whether the current target is editable. Preserve
    // the actor and any confirmation refusal without replaying the key.
    for key in ["Space", "Delete", "Backspace"] {
        let f = fixture(&[CAPABILITY, IDENTITIES_V1]);
        let mut admission = f.admission(
            "edit",
            plan(&f, &command(press(key))).unwrap().operation,
        );
        admission.authority.actor = Some(Actor::Agent);
        f.relay.enqueue(admission).unwrap();
        let frame = f.dispatch();
        assert_eq!(frame["actor"]["kind"], "agent");
        assert_eq!(frame["operation"]["action"], press(key));
        let mut refused = f.result(&frame, "failed", None);
        refused.error = Some(DeviceError {
            code: "approval_required".into(),
            detail: None,
        });
        f.relay
            .accept_result(&f.binding(), "edit", refused)
            .unwrap();
        let receipt = f.relay.receipt("edit").unwrap();
        assert_eq!(receipt.code.unwrap().code, "approval_required");
        assert_eq!(receipt.detail.unwrap()["reason"], "send_confirmation");
        assert!(f.stream.receiver.try_recv().is_err());
    }
}

#[test]
fn browser_edit_actions_closed_receipts_and_no_replay_on_partial_input() {
    let root = std::env::temp_dir().join(format!("edit-{}", uuid::Uuid::new_v4()));
    let repo = RequestIdempotencyRepository::open(&root, "fixture".into()).unwrap();
    let scope = format!("browser:{}:session:{}:d", "a".repeat(64), "b".repeat(64));
    let cases = [
        (double(), None),
        (
            double(),
            Some(json!({"kind":"tab.act","pageGeneration":1,"clickCount":1})),
        ),
        (
            double(),
            Some(json!({"kind":"tab.act","pageGeneration":1,"newTab":null})),
        ),
        (
            double(),
            Some(json!({"kind":"tab.act","pageGeneration":1,"navigation":"invalid"})),
        ),
        (
            press("End"),
            Some(json!({"kind":"tab.act","pageGeneration":1,"navigation":"started"})),
        ),
        (
            press("Home"),
            Some(json!({"kind":"tab.act","pageGeneration":1,"newTab":true})),
        ),
        (
            batch(double()),
            Some(json!({"kind":"tab.actBatch","steps":[{"status":"done"}]})),
        ),
        (
            batch(double()),
            Some(
                json!({"kind":"tab.actBatch","steps":[{"status":"done"},{"status":"failed","kind":"click","code":"stale_ref"}]}),
            ),
        ),
        (
            batch(double()),
            Some(
                json!({"kind":"tab.actBatch","steps":[{"status":"done"},{"status":"failed","ref":"other","code":"stale_ref"}]}),
            ),
        ),
        (
            batch(double()),
            Some(
                json!({"kind":"tab.actBatch","steps":[{"status":"done"},{"status":"done","value":"x".repeat(513)}]}),
            ),
        ),
    ];
    for (i, (action, reply)) in cases.into_iter().enumerate() {
        let f = fixture(&[CAPABILITY, ACTION_BATCH_V1, ACTION_BATCH_READBACK_V1]);
        let op = plan(&f, &command(action)).unwrap().operation;
        let id = format!("write-{i}");
        let mut admission = f.admission(&id, op.clone());
        let BeginRequest::Forward(claim) = repo
            .begin_for_method("browser/write", &scope, &id, &op)
            .unwrap()
        else {
            panic!()
        };
        admission.claim = Some(claim);
        f.relay.enqueue(admission).unwrap();
        let frame = f.dispatch();
        if let Some(value) = reply {
            f.relay
                .accept_result(
                    &f.binding(),
                    &id,
                    f.result(&frame, "succeeded", Some(value)),
                )
                .unwrap();
        } else {
            f.relay.disconnect(
                "d",
                f.registration["connectionGeneration"].as_str().unwrap(),
            );
        }
        let receipt = f.relay.receipt(&id).unwrap();
        assert_eq!(receipt.status, Status::OutcomeUnknown, "{i}");
        assert_eq!(f.relay.metadata(&id).unwrap()["requestId"], id);
        agent_api::settle_receipt(&repo, &receipt).unwrap();
        assert!(matches!(
            repo.begin(&scope, &id, &op).unwrap(),
            BeginRequest::OutcomeUnknown
        ));
        assert!(f.stream.receiver.try_recv().is_err());
    }
    drop(repo);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn browser_edit_actions_batch_readback_stays_bound_to_steps_and_capabilities() {
    for readback in [true, false] {
        let mut caps = vec![CAPABILITY, ACTION_BATCH_V1];
        if readback {
            caps.push(ACTION_BATCH_READBACK_V1);
        }
        let f = fixture(&caps);
        admit(&f, batch(double()));
        let frame = f.dispatch();
        let response = json!({"kind":"tab.actBatch","steps":[{"status":"done","value":"a"},
            {"status":"failed","kind":"dblclick","ref":"r2","code":"outcome_unknown"}]});
        f.relay
            .accept_result(
                &f.binding(),
                "edit",
                f.result(&frame, "succeeded", Some(response.clone())),
            )
            .unwrap();
        let receipt = f.relay.receipt("edit").unwrap();
        assert_eq!(receipt.status, Status::OutcomeUnknown);
        assert_eq!(
            f.relay.metadata("edit").unwrap()["status"],
            "outcome_unknown"
        );
        if readback {
            let projected = body(&receipt.content.unwrap().value);
            assert_eq!(projected["steps"], response["steps"]);
            assert_eq!(projected["error"]["code"], "outcome_unknown");
            assert_eq!(projected["error"]["requestId"], "edit");
            assert!(projected["error"]["message"]
                .as_str()
                .unwrap()
                .contains("Do not automatically replay"));
        } else {
            assert!(receipt.content.is_none());
        }
        assert!(f.stream.receiver.try_recv().is_err());
    }
}

#[test]
fn browser_edit_actions_script_keeps_single_step_and_real_error_ids() {
    if script::node().is_none() {
        eprintln!("no supported Node: browser 2F kernel test skipped");
        return;
    }
    struct Session(String);
    impl Drop for Session {
        fn drop(&mut self) {
            script::reset_for_test(&self.0);
        }
    }
    let session = Session(format!("cutex.edit-{}", uuid::Uuid::new_v4()));
    let mut calls = Vec::new();
    let ok = script::run(
        &session.0,
        "edit",
        "Edit",
        r#"
      const t=browser.tab("g");
      await t.press("r2","Ctrl+A");
      await t.press("r2","x");
      return await t.dblclick("r2",{title:"Edit row"});
    "#,
        &mut |_, tool, args| {
            assert_eq!(tool, "browser_act");
            calls.push(args.clone());
            results::text_result(json!({"kind":"tab.act","pageGeneration":1}))
        },
    )
    .unwrap();
    let report = body(&ok.content);
    assert!(!ok.failed, "{report}");
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0]["action"], press("Ctrl+A"));
    assert_eq!(calls[1]["action"], press("x"));
    assert_eq!(
        calls[2],
        json!({"guestId":"g","title":"Edit row","action":double()})
    );
    assert_eq!(report["steps"][2]["kind"], "dblclick");
    assert!(report["steps"][2]["requestId"].is_string());
    assert!(report["steps"][2].get("ref").is_none());
    for (i, (action, expected)) in [
        ("press('r2','Ctrl+V')", "invalid_request"),
        ("dblclick('r2',{count:2})", "invalid_request"),
        ("dblclick('r2')", "unsupported_operation"),
        ("press('r2','Meta+A')", "unsupported_operation"),
        ("dblclick('r2')", "outcome_unknown"),
        ("press('r2','A')", "invalid_request"),
    ]
    .into_iter()
    .enumerate()
    {
        let call = format!("await browser.tab('g').{action}");
        let caught = format!("try {{ {call} }} catch(e) {{return {{code:e.code, requestId:e.requestId, message:e.message,details:e.details}}}}");
        let mut errors = Vec::new();
        for (n, code) in [caught, call].into_iter().enumerate() {
            let mut requested = None;
            let run = script::run(
                &session.0,
                &format!("failure-{i}-{n}"),
                "Edit",
                &code,
                &mut |id, _, _| {
                    assert!(requested.replace(id.to_owned()).is_none(), "replayed input");
                    if expected == "invalid_request" {
                        assert_eq!(action, "press('r2','A')");
                        let mut refusal = results::text_result(json!({"error":{"code":"invalid_request",
                            "message":"Needs an editable field","details":{"stage":"check_target","reason":"not_editable"}}}));
                        refusal["isError"] = json!(true);
                        mcp::tag_request(refusal, id)
                    } else if expected == "outcome_unknown" {
                        mcp::tag_request(mcp::failure("outcome_unknown"), id)
                    } else {
                        assert_eq!(expected, "unsupported_operation");
                        mcp::failure("unsupported_operation")
                    }
                },
            )
            .unwrap();
            let response = body(&run.content);
            let error: Value = if n == 0 {
                serde_json::from_str(response["output"].as_str().unwrap()).unwrap()
            } else {
                response["error"].clone()
            };
            assert_eq!(error["code"], expected, "{response}");
            let rejected_target = action == "press('r2','A')";
            assert_eq!(
                requested.is_some(),
                expected != "invalid_request" || rejected_target
            );
            let real_id = if expected == "outcome_unknown" || rejected_target {
                requested.as_deref()
            } else {
                None
            };
            assert_eq!(error["requestId"].as_str(), real_id);
            assert_eq!(response["steps"][0]["requestId"].as_str(), real_id);
            if rejected_target {
                assert_eq!(
                    error["details"],
                    json!({"stage":"check_target","reason":"not_editable"})
                );
            }
            if expected == "unsupported_operation" {
                assert!(error["message"].as_str().unwrap().contains(CAPABILITY));
            }
            if i == 0 {
                assert_eq!(error["details"][0]["reason"], "unsupported_key");
                assert!(error["message"].as_str().unwrap().contains("Meta+A"));
            }
            errors.push(error);
        }
        assert_eq!(errors[0]["details"], errors[1]["details"]);
        assert_eq!(errors[0]["message"], errors[1]["message"]);
    }
}

use super::*;
use crate::agent_bus::mcp_browser;
use crate::browser_relay::{agent_api, click_dialog::bound_click, results, script};
use std::sync::atomic::{AtomicBool, Ordering};

fn click() -> Value {
    json!({"kind":"click","ref":"r","dialog":{"type":"prompt","response":"accept","message":"Name?","text":"hi","timeoutMs":5000}})
}

fn applied() -> Value {
    json!({"dialogId":"dlg:1","actualType":"prompt","matched":true,"handled":true,"responseApplied":true,"expired":false})
}

fn command(action: Value, batch: bool) -> AgentCommand {
    let mut arguments = json!({"title":"Local probe","guestId":"g"});
    if batch {
        arguments["actions"] = json!([{"kind":"fill","ref":"input","text":"ok"},action]);
    } else {
        arguments["action"] = action;
    }
    AgentCommand {
        request_id: "write".into(),
        tool: "browser_act".into(),
        arguments,
    }
}

fn fixture(features: &[&str]) -> Fixture {
    let f = Fixture::with_capabilities(features.iter().map(|s| s.to_string()).collect());
    let mut state = f.relay.state.lock().unwrap();
    let lease = state.leases.get_mut(&f.lease).unwrap();
    lease.page_generation = Some(1);
    lease.refs.extend(["r".to_string(), "input".to_string()]);
    drop(state);
    f
}

fn planned(f: &Fixture, input: &AgentCommand) -> Result<Admission> {
    let mut a = f.admission(&input.request_id, operation(input)?);
    a.plan = f.relay.plan(&a.authority.agent, input)?;
    Ok(a)
}

#[test]
fn browser_click_dialog_confirmation_hint_requires_the_registered_capability() {
    for features in [&[IDENTITIES_V1, CLICK_DIALOG_V1][..], &[IDENTITIES_V1][..]] {
        let f = fixture(features);
        let input = command(json!({"kind":"dialog","response":"accept"}), false);
        let mut admission = planned(&f, &input).unwrap();
        admission.authority.actor = Some(Actor::Agent);
        f.relay.enqueue(admission).unwrap();
        let frame = f.dispatch();
        let mut result = f.result(&frame, "failed", None);
        result.error = Some(DeviceError {
            code: "permission_denied".into(),
            detail: Some(json!({"reason":DIALOG_ACCEPT_NEEDS_BOUND_CLICK,"rule":CLICK_WITH_DIALOG_RULE})),
        });
        f.relay.accept_result(&f.binding(), &input.request_id, result).unwrap();
        let detail = f.relay.receipt(&input.request_id).unwrap().detail.unwrap();
        assert_eq!(detail["reason"], DIALOG_ACCEPT_NEEDS_BOUND_CLICK);
        assert_eq!(detail["rule"].as_str(), features.contains(&CLICK_DIALOG_V1).then_some(CLICK_WITH_DIALOG_RULE));
        let dir = std::env::temp_dir().join(format!("browser-dialog-duplicate-{}", uuid::Uuid::new_v4()));
        let repo = crate::management::v2::request_idempotency::RequestIdempotencyRepository::open(
            &dir, "fixture".into(),
        ).unwrap();
        let reply = agent_api::duplicate_wait_for_test(&f.relay, &repo, &input.request_id).unwrap();
        assert_eq!(reply.status, 403);
        assert_eq!(reply.value["error"]["details"], detail);
        assert!(f.stream.receiver.try_recv().is_err());
        drop(repo);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn browser_click_dialog_prompt_refusal_matches_only_an_omitted_text() {
    for batch in [false, true] {
        let cases = [
            ("missing", None, true, true),
            ("prefilled", None, false, false),
            ("empty", Some(""), false, false),
            ("mismatched-refusal", Some(""), true, false),
        ];
        for (id, text, refused, reason_expected) in cases {
            let f = fixture(&[CLICK_DIALOG_V1, ACTION_BATCH_V1]);
            let mut action = click();
            match text {
                Some(value) => action["dialog"]["text"] = json!(value),
                None => { action["dialog"].as_object_mut().unwrap().remove("text"); }
            }
            let mut input = command(action.clone(), batch);
            input.request_id = id.into();
            f.relay.enqueue(planned(&f, &input).unwrap()).unwrap();
            let frame = f.dispatch();
            let wire = bound_click(&frame["operation"]).unwrap();
            assert_eq!(wire["dialog"].get("text").and_then(Value::as_str), text);
            let settled = if refused {
                let mut result = f.result(&frame, "failed", None);
                result.error = Some(DeviceError {
                    code: "permission_denied".into(),
                    detail: Some(json!({"reason":DIALOG_PROMPT_NEEDS_EXPLICIT_TEXT,"rule":CLICK_WITH_DIALOG_RULE,
                        "url":"https://example.com/private","text":"private"})),
                });
                result
            } else {
                let response = if batch {
                    json!({"kind":"tab.actBatch","steps":[{"status":"done"},{"status":"done","dialog":applied()}]})
                } else {
                    json!({"kind":"tab.act","dialog":applied(),"pageGeneration":1})
                };
                f.result(&frame, "succeeded", Some(response))
            };
            f.relay.accept_result(&f.binding(), id, settled).unwrap();
            let receipt = f.relay.receipt(id).unwrap();
            if refused {
                assert_eq!(receipt.status, Status::Failed);
                assert_eq!(receipt.code.unwrap().code, "permission_denied");
                assert!(receipt.content.is_none());
                let detail = receipt.detail.unwrap();
                if reason_expected {
                    assert_eq!(detail, json!({"reason":DIALOG_PROMPT_NEEDS_EXPLICIT_TEXT}));
                } else {
                    assert!(detail["reason"].is_null());
                    assert!(detail["rule"].is_null());
                }
            } else {
                assert_eq!(receipt.status, Status::Succeeded);
                assert!(receipt.content.is_some());
            }
            assert!(f.stream.receiver.try_recv().is_err());
        }
    }
}

#[test]
fn browser_click_dialog_strict_model_and_management() {
    for batch in [false, true] {
        let mut action = click();
        action["dialog"]["message"] = json!("🪐".repeat(4096));
        action["dialog"]["text"] = json!("🪐".repeat(4096));
        let good = command(action, batch);
        good.validate().unwrap();
        mcp_browser::validate_model_arguments("browser_act", &good.arguments).unwrap();
        for (field, bad) in [
            ("message", json!("🪐".repeat(4097))),
            ("text", json!("x".repeat(4097))),
            ("timeoutMs", json!(0)),
            ("timeoutMs", json!(5001)),
            ("timeoutMs", json!(1.5)),
            ("type", json!("beforeunload")),
            ("type", json!("confirm")),
            ("response", json!("dismiss")),
            ("response", json!("ignore")),
            ("message", Value::Null),
            ("triggerRequestId", json!("x")),
        ] {
            let mut a = click();
            a["dialog"][field] = bad;
            let input = command(a, batch);
            assert!(input.validate().is_err(), "{field}");
            assert!(
                mcp_browser::validate_model_arguments("browser_act", &input.arguments).is_err()
            );
        }
        for action in [
            json!({"kind":"click","ref":"r","dialog":null}),
            json!({"kind":"check","ref":"r","dialog":click()["dialog"]}),
        ] {
            assert!(command(action, batch).validate().is_err());
        }
    }
    let mut input = command(click(), true);
    input.arguments["actions"].as_array_mut().unwrap().reverse();
    assert!(input.validate().is_err());
}

#[test]
fn browser_click_dialog_negotiates_before_any_input() {
    let legacy = fixture(&[]);
    let other = fixture(&[ACTION_BATCH_V1, "browser-click-dialog-v2"]);
    for f in [&legacy, &other] {
        for batch in [false, true] {
            assert_eq!(
                planned(f, &command(click(), batch)).err().unwrap().code,
                "unsupported_operation"
            );
        }
        assert!(f.stream.receiver.try_recv().is_err());
        for action in [
            json!({"kind":"click","ref":"r"}),
            json!({"kind":"dialog","response":"accept","promptText":"hi"}),
        ] {
            let plan = planned(f, &command(action.clone(), false)).unwrap().plan;
            assert_eq!(plan.operation, json!({"kind":"tab.act","action":action}));
        }
    }
    let f = fixture(&[CLICK_DIALOG_V1]);
    assert_eq!(
        planned(&f, &command(click(), true)).err().unwrap().code,
        "browser_action_batch_unavailable"
    );
    let mut wrong = f.admission("actor", Value::Null).authority.agent;
    wrong.session = "cutex.other".into();
    assert!(f.relay.plan(&wrong, &command(click(), false)).is_err());
    let f = fixture(&[CLICK_DIALOG_V1, ACTION_BATCH_V1]);
    let a = planned(&f, &command(click(), true)).unwrap();
    f.relay.enqueue(a).unwrap();
    let marker = f.stream.receiver.recv().unwrap();
    f.relay
        .state
        .lock()
        .unwrap()
        .leases
        .get_mut(&f.lease)
        .unwrap()
        .refs
        .remove("r");
    assert!(f
        .relay
        .prepare_frame(&f.binding(), &marker)
        .unwrap()
        .is_none());
    assert_eq!(
        f.relay.receipt("write").unwrap().code.unwrap().code,
        "stale_ref"
    );
    assert!(f.stream.receiver.try_recv().is_err());
}

#[test]
fn browser_click_dialog_receipt_cannot_be_spoofed() {
    let project = |dialog: Value| {
        results::project_for(
            json!({"kind":"tab.act","pageGeneration":1,"dialog":dialog}),
            "tab.act",
            false,
            Some("prompt"),
        )
    };
    assert!(project(applied()).is_ok());
    for (field, bad) in [
        ("triggerRequestId", json!("spoof")),
        ("message", json!("secret")),
        ("text", json!("secret")),
        ("actualType", json!("alert")),
        ("actualType", json!("beforeunload")),
        ("reason", json!("mismatch")),
        ("dialogId", json!("a".repeat(129))),
        ("dialogId", json!("")),
        ("dialogId", json!("abc def")),
        ("dialogId", Value::Null),
        ("matched", json!(false)),
        ("handled", json!(false)),
        ("expired", json!(true)),
    ] {
        let mut d = applied();
        d[field] = bad;
        assert!(project(d).is_err(), "{field}");
    }
    for reason in [
        "not_opened",
        "expired",
        "navigation",
        "mismatch",
        "cancelled",
        "response_failed",
        "trigger_failed",
    ] {
        let mut d = json!({"matched":false,"handled":false,"responseApplied":false,"expired":reason=="expired","reason":reason});
        if reason == "mismatch" {
            d["actualType"] = json!("beforeunload");
        }
        assert!(project(d).is_ok(), "{reason}");
    }
    assert!(project(Value::Null).is_err());
    assert!(results::project(
        json!({"kind":"tab.act","pageGeneration":1,"dialog":applied()}),
        "tab.act"
    )
    .is_err());
    for steps in [
        json!([{"status":"done","dialog":applied()},{"status":"done"}]),
        json!([{"status":"done","dialog":applied(),"value":"secret"}]),
        json!([{"status":"failed","code":"stale_ref"},{"status":"not_run","dialog":applied()}]),
        json!([{"status":"failed","kind":"fill","code":"stale_ref","dialog":applied()}]),
    ] {
        assert!(results::project_for(
            json!({"kind":"tab.actBatch","steps":steps}),
            "tab.actBatch",
            false,
            Some("prompt")
        )
        .is_err());
    }
}

#[test]
fn browser_click_dialog_observation_only_for_current_authority() {
    let f = fixture(&[CLICK_DIALOG_V1, ACTION_BATCH_V1]);
    let mut a = planned(&f, &command(click(), true)).unwrap();
    let live = Arc::new(AtomicBool::new(true));
    let check = live.clone();
    a.authority.identity_current = Arc::new(move || check.load(Ordering::SeqCst));
    f.relay.enqueue(a).unwrap();
    let frame = f.dispatch();
    assert_eq!(frame["operation"]["actions"][1], click());
    let result = json!({"kind":"tab.actBatch","steps":[{"status":"done"},{"status":"done","dialog":applied()}]});
    let response = f.result(&frame, "succeeded", Some(result));
    f.relay
        .accept_result(&f.binding(), "write", response)
        .unwrap();
    f.relay.delivered("write");
    let metadata = f.relay.metadata("write").unwrap();
    assert_eq!(metadata["dialog"], applied());
    assert!(!metadata.to_string().contains("Name?"));
    assert_eq!(metadata["resultRetained"], false);
    live.store(false, Ordering::SeqCst);
    let status_only =
        json!({"requestId":"write","status":"succeeded","resultRetained":false,"error":null});
    assert_eq!(f.relay.metadata("write").unwrap(), status_only);
    live.store(true, Ordering::SeqCst);
    state::revoke_lease(
        &mut f.relay.state.lock().unwrap(),
        &f.lease,
        "lease_revoked",
    );
    assert_eq!(f.relay.metadata("write").unwrap(), status_only);
}

#[test]
fn browser_click_dialog_timeout_never_replays_or_reuses_policy() {
    let f = fixture(&[CLICK_DIALOG_V1]);
    let input = command(click(), false);
    f.relay.enqueue(planned(&f, &input).unwrap()).unwrap();
    let frame = f.dispatch();
    f.relay.cancel("write", "deadline_exceeded").unwrap();
    let late = f.result(
        &frame,
        "succeeded",
        Some(json!({"kind":"tab.act","pageGeneration":1,"dialog":applied()})),
    );
    assert!(f.relay.accept_result(&f.binding(), "write", late).unwrap());
    f.relay.enqueue(planned(&f, &input).unwrap()).unwrap();
    assert_eq!(
        f.relay.receipt("write").unwrap().status,
        Status::OutcomeUnknown
    );
    assert!(f.relay.metadata("write").unwrap().get("dialog").is_none());
    let mut bare = command(json!({"kind":"click","ref":"r"}), false);
    bare.request_id = "next".into();
    f.relay.enqueue(planned(&f, &bare).unwrap()).unwrap();
    let mut next = f.stream.receiver.recv().unwrap();
    if next["kind"] == "cancel" {
        next = f.stream.receiver.recv().unwrap();
    }
    let next = f.relay.prepare_frame(&f.binding(), &next).unwrap().unwrap();
    assert_eq!(next["requestId"], "next");
    assert!(next["operation"]["action"].get("dialog").is_none());
    assert!(f.stream.receiver.try_recv().is_err());
}

#[test]
fn browser_click_dialog_node_one_frame_and_original_status_id() {
    // Kernel publication and startup must share one runtime directory.
    if crate::test_support::test_runs_in_private_home(
        "browser_relay::commands::tests::click_dialog::browser_click_dialog_node_one_frame_and_original_status_id",
    ) {
        return;
    }
    if script::node().is_none() {
        eprintln!("skipping click dialog test without Node 24");
        return;
    }
    let session = format!("cutex.dialog-{}", uuid::Uuid::new_v4());
    let f = fixture(&[CLICK_DIALOG_V1]);
    let mut id = String::new();
    let mut writes = 0;
    let run=script::run(&session,"real-trigger","Local probe",r#"
        const t = browser.tab('g');
        const result = await t.click("r", {dialog:{type:"prompt",message:"Name?",response:"accept",text:"hi",timeoutMs:5000}});
        const status = await browser.status(result.dialog.triggerRequestId);
        return [result.dialog, status.dialog];
    "#,&mut |request,tool,args| {
        if tool=="browser_status_lookup" {
            assert_ne!(request,id);
            assert_eq!(args["requestId"],id);
            return results::text_result(f.relay.metadata(&id).unwrap());
        }
        assert_eq!(tool,"browser_act");
        writes+=1;
        let input=AgentCommand {request_id:request.into(),tool:tool.into(),arguments:args.clone()};
        f.relay.enqueue(planned(&f,&input).unwrap()).unwrap();
        let frame=f.dispatch();
        assert_eq!(frame["operation"]["action"],click());
        id=frame["requestId"].as_str().unwrap().to_owned();
        let reply=f.result(&frame,"succeeded",Some(json!({"kind":"tab.act","pageGeneration":1,"dialog":applied()})));
        f.relay.accept_result(&f.binding(),&id,reply).unwrap();
        let content=f.relay.receipt(&id).unwrap().content.unwrap().value.as_ref().clone();
        f.relay.delivered(&id);
        content
    }).unwrap();
    script::reset_for_test(&session);
    assert_eq!(writes, 1);
    assert!(f.stream.receiver.try_recv().is_err());
    assert!(!run.failed, "{}", run.content);
    let report: Value =
        serde_json::from_str(run.content["content"][0]["text"].as_str().unwrap()).unwrap();
    let output: Value = serde_json::from_str(report["output"].as_str().unwrap()).unwrap();
    let mut expected = applied();
    expected["triggerRequestId"] = json!(id);
    assert_eq!(output, json!([expected, expected]));
    assert_eq!(report["steps"][0]["requestId"], id);
    assert!(report["steps"][1].get("requestId").is_none());
    assert_eq!(report["steps"][0]["dialog"]["responseApplied"], true);
    assert!(!report.to_string().contains("Name?"));
    eprintln!("Node prompt: {writes} click frame, wire and status ID {id}");
}

#[test]
fn browser_click_dialog_reused_ref_and_paused_tab_block_the_whole_batch() {
    let f = fixture(&[CLICK_DIALOG_V1, ACTION_BATCH_V1, TAB_OBSERVATION_V1]);
    let input = command(click(), true);
    let replace_page = |page| {
        f.relay
            .state
            .lock()
            .unwrap()
            .leases
            .get_mut(&f.lease)
            .unwrap()
            .page_generation = Some(page);
    };
    let old = planned(&f, &input).unwrap();
    replace_page(2);
    assert_eq!(f.relay.enqueue(old).unwrap_err().code, "stale_ref");
    assert!(f.stream.receiver.try_recv().is_err());
    f.relay.enqueue(planned(&f, &input).unwrap()).unwrap();
    replace_page(3);
    let marker = f.stream.receiver.recv().unwrap();
    assert!(f
        .relay
        .prepare_frame(&f.binding(), &marker)
        .unwrap()
        .is_none());
    assert_eq!(
        f.relay.receipt("write").unwrap().code.unwrap().code,
        "stale_ref"
    );
    let paused = TabObservation {
        lease_id: f.lease.clone(),
        page_generation: 3,
        committed_url: None,
        pending_url: None,
        title: "Test".into(),
        loading: false,
        controller: TabController::Owner,
        availability: TabAvailability::Paused,
    };
    f.relay
        .heartbeat_observation(
            &f.binding(),
            Duration::from_secs(30),
            false,
            Some(vec![paused]),
        )
        .unwrap();
    assert_eq!(planned(&f, &input).err().unwrap().code, "owner_paused");
    assert!(f.stream.receiver.try_recv().is_err());
}

#[test]
fn browser_click_dialog_node_batch_confirm_and_local_refusals() {
    if crate::test_support::test_runs_in_private_home(
        "browser_relay::commands::tests::click_dialog::browser_click_dialog_node_batch_confirm_and_local_refusals",
    ) {
        return;
    }
    if script::node().is_none() {
        eprintln!("skipping click dialog test without Node 24");
        return;
    }
    let session = format!("cutex.dialog-{}", uuid::Uuid::new_v4());
    let mut ids = Vec::new();
    let run=script::run(&session,"batch-trigger","Local probe",r#"
        const t = browser.tab('g');
        const receipts = [];
        for (const response of ['accept','dismiss']) {
          const batch = await t.act([{kind:'fill',ref:'input',text:'ok'},
            {kind:'click',ref:'r',dialog:{type:'confirm',response}}],{snapshot:true});
          receipts.push(batch.steps[1].dialog);
        }
        return receipts;
    "#,&mut |request,tool,args| {
        assert_eq!(tool,"browser_act");
        assert!(args.get("action").is_none());
        assert_eq!(args["snapshot"],true);
        assert_eq!(args["actions"][1]["dialog"]["response"],["accept","dismiss"][ids.len()]);
        ids.push(request.to_owned());
        let result=json!({"kind":"tab.actBatch","steps":[{"status":"done"},{"status":"done","dialog":{
            "actualType":"confirm","matched":true,"handled":true,"responseApplied":true,"expired":false}}]});
        results::project_for(result,"tab.actBatch",false,Some("confirm")).unwrap().content
    }).unwrap();
    assert!(!run.failed, "{}", run.content);
    assert_eq!(ids.len(), 2);
    let report: Value =
        serde_json::from_str(run.content["content"][0]["text"].as_str().unwrap()).unwrap();
    let output: Value = serde_json::from_str(report["output"].as_str().unwrap()).unwrap();
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(output[i]["triggerRequestId"], *id);
        assert_eq!(report["steps"][i]["requestId"], *id);
    }
    let mut local =
        |_: &str, _: &str, _: &Value| -> Value { panic!("invalid action reached desktop") };
    let invalid = script::run(
        &session,
        "invalid-bound",
        "Local probe",
        r#"
        const t = browser.tab("g");
        const errors = [];
        for(const action of [
          () => t.click("r",{dialog:undefined}),
          () => t.click("r",{dialog:{type:"confirm",response:"accept",text:"secret"}}),
          () => t.act([{kind:"click",ref:"r",dialog:null}]),
          () => t.act([{kind:"click",ref:"r"}],{dialog:{type:"alert",response:"accept"}})
        ]) {
          try { await action() } catch(e) { errors.push([e.code,!!e.requestId]) }
        }
        return errors;
    "#,
        &mut local,
    )
    .unwrap();
    let b: Value =
        serde_json::from_str(invalid.content["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!(!b.to_string().contains("secret"));
    let caught: Value = serde_json::from_str(b["output"].as_str().unwrap()).unwrap();
    assert_eq!(caught, json!(vec![json!(["invalid_request", false]); 4]));
    let denied = script::run(
        &session,
        "unsupported-bound",
        "Local probe",
        r#"
        return await browser.tab('g').click('r',{dialog:{type:'alert',response:'dismiss'}});
    "#,
        &mut |_, _, _| mcp_browser::failure("unsupported_operation"),
    )
    .unwrap();
    script::reset_for_test(&session);
    let b: Value =
        serde_json::from_str(denied.content["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!(denied.failed);
    assert_eq!(b["error"]["code"], "unsupported_operation");
    assert!(b["error"]["hint"]
        .as_str()
        .unwrap()
        .contains(CLICK_DIALOG_V1));
    assert!(b["error"].get("requestId").is_none());
    assert!(b["steps"][0].get("requestId").is_none());
}

#[test]
fn browser_click_dialog_node_preserves_terminal_refusal() {
    // Keep the published Node kernel alive until the ready handshake.
    if crate::test_support::test_runs_in_private_home(
        "browser_relay::commands::tests::click_dialog::browser_click_dialog_node_preserves_terminal_refusal",
    ) {
        return;
    }
    if script::node().is_none() {
        eprintln!("skipping click dialog test without Node 24");
        return;
    }
    let session = format!("cutex.dialog-{}", uuid::Uuid::new_v4());
    for (code, reason, action, details) in [
        ("permission_denied", DIALOG_ACCEPT_NEEDS_BOUND_CLICK,
            r#"return await browser.tab("g").act({kind:"dialog",response:"accept"});"#,
            json!({"reason":DIALOG_ACCEPT_NEEDS_BOUND_CLICK,"rule":CLICK_WITH_DIALOG_RULE})),
        ("approval_required", DIALOG_ACCEPT_NEEDS_BOUND_CLICK,
            r#"return await browser.tab("g").act({kind:"dialog",response:"accept"});"#,
            json!({"reason":DIALOG_ACCEPT_NEEDS_BOUND_CLICK})),
        ("permission_denied", DIALOG_PROMPT_NEEDS_EXPLICIT_TEXT,
            r#"return await browser.tab("g").click("r",{dialog:{type:"prompt",response:"accept"}});"#,
            json!({"reason":DIALOG_PROMPT_NEEDS_EXPLICIT_TEXT})),
    ] {
        let mut sent = Vec::new();
        let result = script::run(&session, &format!("{code}-{reason}"), "Local probe", action,
            &mut |request, tool, args| {
                sent.push(request.to_owned());
                assert_eq!(tool, "browser_act");
                if reason == DIALOG_PROMPT_NEEDS_EXPLICIT_TEXT {
                    assert!(args["action"]["dialog"].get("text").is_none());
                }
                let error = json!({"error":{"code":code,"details":details,"message":"The desktop refused input."}});
                mcp_browser::tag_request(json!({"isError":true,"content":[{"type":"text","text":error.to_string()}]}), request)
            },
        ).unwrap();
        assert!(result.failed);
        assert_eq!(sent.len(), 1);
        let body: Value = serde_json::from_str(result.content["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(body["error"]["code"], code);
        assert_eq!(body["error"]["details"], details);
        assert_eq!(body["error"]["requestId"], sent[0]);
        assert_eq!(body["steps"][0]["error"], code);
    }
    script::reset_for_test(&session);
}

#[test]
fn browser_click_dialog_old_host_omission_and_strict_status() {
    // Simulate a new desktop connected to the old strict host contract.
    let old_click = json!({"type":"object","properties":{"kind":{"const":"click"},"ref":{"type":"string"}},
        "required":["kind","ref"],"additionalProperties":false});
    let old_host = jsonschema::validator_for(&old_click).unwrap();
    let bare = json!({"kind":"click","ref":"r"});
    assert!(old_host.is_valid(&bare));
    assert!(!old_host.is_valid(&click()));
    let f = fixture(&[CLICK_DIALOG_V1]);
    let plan = planned(&f, &command(bare, false)).unwrap().plan;
    assert!(old_host.is_valid(&plan.operation["action"]));
    assert!(results::project(json!({"kind":"tab.act","pageGeneration":1}), "tab.act").is_ok());
    for body in [
        json!({"status":"succeeded","requestId":"other","dialog":applied()}),
        json!({"status":"outcome_unknown","requestId":"earlier","dialog":applied()}),
        json!({"status":"succeeded","requestId":"earlier","dialog":{"triggerRequestId":"spoof"}}),
    ] {
        let result = mcp_browser::invoke_with(
            "lookup",
            mcp_browser::COMMAND,
            &json!({"command":"status","args":{"requestId":"earlier"}}),
            |_, _, _| results::text_result(body.clone()),
        );
        assert_eq!(result["isError"], true);
    }
}

#[test]
fn browser_click_dialog_malformed_or_revoked_after_dispatch_stays_unknown() {
    for revoked in [false, true] {
        let f = fixture(&[CLICK_DIALOG_V1]);
        let input = command(click(), false);
        let mut admission = planned(&f, &input).unwrap();
        let live = Arc::new(AtomicBool::new(true));
        let check = live.clone();
        admission.authority.current = Arc::new(move || check.load(Ordering::SeqCst));
        f.relay.enqueue(admission).unwrap();
        let frame = f.dispatch();
        let mut dialog = applied();
        if revoked {
            live.store(false, Ordering::SeqCst);
        } else {
            dialog["message"] = json!("must not escape");
        }
        let result = f.result(
            &frame,
            "succeeded",
            Some(json!({"kind":"tab.act","pageGeneration":1,"dialog":dialog})),
        );
        f.relay
            .accept_result(&f.binding(), "write", result)
            .unwrap();
        let receipt = f.relay.receipt("write").unwrap();
        assert_eq!(receipt.status, Status::OutcomeUnknown);
        assert!(receipt.content.is_none());
        assert!(f.relay.metadata("write").unwrap().get("dialog").is_none());
        f.relay.enqueue(planned(&f, &input).unwrap()).unwrap();
        while let Ok(event) = f.stream.receiver.try_recv() {
            assert_eq!(event["kind"], "cancel");
        }
    }
}

#[test]
fn browser_click_dialog_lost_reply_preserves_status_without_replaying_or_disclosing() {
    use crate::management::v2::request_idempotency::{BeginRequest, RequestIdempotencyRepository};

    for loss in [
        "identity",
        "paused",
        "owner",
        "unavailable",
        "lease",
        "disconnect",
        "reconnect",
    ] {
        let root = std::env::temp_dir().join(format!("browser-dialog-{}", uuid::Uuid::new_v4()));
        let repo = RequestIdempotencyRepository::open(&root, "fixture".into()).unwrap();
        let f = fixture(&[CLICK_DIALOG_V1, ACTION_EVIDENCE_V1]);
        let input = command(click(), false);
        let mut admission = planned(&f, &input).unwrap();
        let mut other = admission.authority.agent.clone();
        let scope = agent_api::scope(&other, "d");
        let key = format!("{scope}\0write");
        let canonical = json!({"tool":input.tool,"arguments":input.arguments});
        let BeginRequest::Forward(claim) =
            agent_api::begin_command(&repo, &scope, &input, false, &canonical).unwrap()
        else {
            panic!()
        };
        let live = Arc::new(AtomicBool::new(true));
        let check = live.clone();
        admission.authority.identity_current = Arc::new(move || check.load(Ordering::SeqCst));
        admission.claim = Some(claim);
        admission.key = key.clone();
        f.relay.enqueue(admission).unwrap();
        let frame = f.dispatch();
        let action = json!({"kind":"tab.act","pageGeneration":1,"dialog":applied(),
            "evidence":{"trustedEvent":true,"after":"private value"}});
        f.relay
            .accept_result(
                &f.binding(),
                "write",
                f.result(&frame, "succeeded", Some(action)),
            )
            .unwrap();
        let receipt = f.relay.receipt(&key).unwrap();
        agent_api::settle_receipt(&repo, &receipt).unwrap();
        let observed = f.relay.metadata(&key).unwrap();
        assert_eq!(observed["dialog"], applied());
        assert_eq!(observed["evidence"], json!({"trustedEvent":true}));
        assert_eq!(observed["resultRetained"], true);
        // A duplicate before the first delivery can read the live result.
        let duplicate = || agent_api::duplicate_wait_for_test(&f.relay, &repo, &key).unwrap();
        assert!(duplicate().value.to_string().contains("private value"));
        match loss {
            "identity" => live.store(false, Ordering::SeqCst),
            "lease" => f.relay.owner_revoke(&f.binding(), &f.lease).unwrap(),
            "disconnect" => f.relay.disconnect("d", f.binding().generation),
            "reconnect" => {
                let registration = f.relay.state.lock().unwrap().devices["d"]
                    .registration
                    .clone();
                let replacement = f
                    .relay
                    .register(f.identity.clone(), registration, 10000, 30000)
                    .unwrap();
                assert_ne!(replacement["connectionGeneration"], f.binding().generation);
            }
            _ => {
                let tab = TabObservation {
                    lease_id: f.lease.clone(),
                    committed_url: None,
                    pending_url: None,
                    title: "Page".into(),
                    page_generation: 1,
                    loading: false,
                    controller: if loss == "owner" {
                        TabController::Owner
                    } else {
                        TabController::Agent
                    },
                    availability: match loss {
                        "paused" => TabAvailability::Paused,
                        "unavailable" => TabAvailability::Unavailable,
                        _ => TabAvailability::Background,
                    },
                };
                f.relay
                    .state
                    .lock()
                    .unwrap()
                    .devices
                    .get_mut("d")
                    .unwrap()
                    .tab_observations = Some((
                    Instant::now(),
                    [(f.lease.clone(), tab)].into_iter().collect(),
                ));
            }
        }
        let summary =
            json!({"requestId":"write","status":"succeeded","resultRetained":false,"error":null});
        assert_eq!(f.relay.metadata(&key).unwrap(), summary, "{loss}");
        assert!(!f.relay.can_redeliver_action(&receipt), "{loss}");
        let denied = duplicate();
        assert_eq!(
            denied.value["error"]["code"], "request_result_not_retained",
            "{loss}"
        );
        assert_eq!(denied.value["dispatched"], true);
        assert!(denied.delivered.is_none() && denied.retained.is_none());
        for member in ["dialog", "evidence", "private value"] {
            assert!(!denied.value.to_string().contains(member));
        }
        let scope_prefix = agent_api::prefix(&other);
        other.credential_identity.push('x');
        assert!(repo
            .browser_lookup(&agent_api::prefix(&other), "write")
            .unwrap()
            .is_empty());
        other.credential_identity.pop();
        other.session.push('x');
        assert!(repo
            .browser_lookup(&agent_api::prefix(&other), "write")
            .unwrap()
            .is_empty());
        assert!(matches!(
            agent_api::begin_command(&repo, &scope, &input, false, &canonical).unwrap(),
            BeginRequest::Completed(_)
        ));
        f.relay.state.lock().unwrap().requests.remove(&key);
        let stored = repo.browser_lookup(&scope_prefix, "write").unwrap();
        assert_eq!(
            stored[0].metadata.as_ref().unwrap(),
            &json!({"requestId":"write","status":"succeeded","resultRetained":false})
        );
        let reply = duplicate();
        assert_eq!(reply.value["error"]["code"], "request_result_not_retained");
        // The persisted whitelist omits dispatch flags. A missing result
        // must still be non-retryable and must not return a cached body.
        assert_eq!(reply.value["error"]["retryable"], false);
        assert!(reply.retained.is_none() && reply.delivered.is_none());
        assert!(f
            .stream
            .receiver
            .try_iter()
            .all(|marker| marker.get("dispatchSeq").is_none()));
        drop(repo);
        std::fs::remove_dir_all(root).unwrap();
    }
}

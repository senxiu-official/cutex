//! One synthetic device behind the real script broker and lease machinery.
//! Keep cross-feature cases separate from each feature's mixed-version tests.
use super::*;
use crate::agent_bus::mcp_browser;
use crate::browser_relay::{content, edit_actions, results, script, script_capabilities};
use crate::management::v2::schema_export::validator;
use std::sync::atomic::{AtomicBool, Ordering};

const JOINT: &[&str] = &[
    ACTION_EVIDENCE_V1,
    ERROR_DETAIL_V1,
    LOCATOR_V1,
    CLICK_DIALOG_V1,
    content::CAPABILITY,
    edit_actions::CAPABILITY,
    ACTION_BATCH_V1,
    ACTION_BATCH_READBACK_V1,
];

fn fixture() -> Fixture {
    Fixture::with_capabilities(JOINT.iter().copied().map(String::from).collect())
}

fn matched() -> Value {
    json!({"kind":"tab.find","pageGeneration":1,"snapshotId":2,"url":"https://example.test/",
        "nodes":[{"ref":"fresh","name":"Edit","role":"button","disabled":false,"expanded":false}],
        "match":{"matched":true,"count":1,"elapsedMs":2,"enabled":true,"visible":true},"truncated":false})
}

fn dialog() -> Value {
    json!({"dialogId":"fixture","actualType":"prompt","matched":true,"handled":true,
        "responseApplied":true,"expired":false})
}

fn observation() -> Value {
    json!({"kind":"tab.snapshot","pageGeneration":1,"snapshotId":3,"url":"https://example.test/",
        "nodes":[{"ref":"fresh","name":"Edit","role":"button","checked":false}],"truncated":false})
}

fn act() -> Value {
    json!({"kind":"tab.act","pageGeneration":1,"evidence":{"downAck":true,"upAck":true,
        "trustedEvent":true,"before":"fixture-visible","after":"changed","changed":true}})
}

fn call(
    f: &Fixture,
    id: &str,
    tool: &str,
    args: &Value,
    raw: Value,
    live: Arc<AtomicBool>,
) -> Value {
    let input = AgentCommand {
        request_id: id.into(),
        tool: tool.into(),
        arguments: args.clone(),
    };
    let mut a = f.admission(id, operation(&input).unwrap());
    a.plan = f.relay.plan(&a.authority.agent, &input).unwrap();
    a.authority.identity_current = Arc::new(move || live.load(Ordering::SeqCst));
    f.relay.enqueue(a).unwrap();
    let frame = f.dispatch();
    assert_eq!(frame["operation"], operation(&input).unwrap());
    f.relay
        .accept_result(&f.binding(), id, f.result(&frame, "succeeded", Some(raw)))
        .unwrap();
    let receipt = f.relay.receipt(id).unwrap();
    assert_eq!(receipt.status, Status::Succeeded, "{:?}", receipt.code);
    let result = receipt.content.unwrap().value.as_ref().clone();
    f.relay.delivered(id);
    mcp_browser::validate_result(result).unwrap()
}

struct Session(String);
impl Drop for Session {
    fn drop(&mut self) {
        script::reset_for_test(&self.0);
    }
}

#[test]
fn browser_joint_locator_dialog_expect_read_dblclick_and_status() {
    // The kernel is published and launched from the default runtime directory.
    if crate::test_support::test_runs_in_private_home(
        "browser_relay::commands::tests::joint::browser_joint_locator_dialog_expect_read_dblclick_and_status",
    ) {
        return;
    }
    if script::node().is_none() {
        eprintln!("no supported Node: joint browser test skipped");
        return;
    }
    let f = fixture();
    let live = Arc::new(AtomicBool::new(true));
    let session = Session(format!("cutex.joint-{}", uuid::Uuid::new_v4()));
    let mut commands = Vec::new();
    let mut click_id = String::new();
    let mut dbl_id = String::new();
    let run = script::run(
        &session.0,
        "joint",
        "Edit",
        r#"
        const tab = browser.tab("g");
        const edit = tab.playwright.getByRole("button",{name:"Edit"});
        for (const bad of [undefined, {}, {type:"confirm",response:"accept",text:"hidden"}]) {
            try { await edit.click({dialog:bad}); throw new Error("invalid dialog accepted"); }
            catch (e) { if (e.code !== "invalid_request") throw e; }
        }
        try { await edit.dblclick({dialog:{type:"prompt",response:"accept"}}); throw new Error("invalid dblclick accepted"); }
        catch (e) { if (e.code !== "invalid_request") throw e; }
        const clicked = await edit.click({dialog:{type:"prompt",response:"accept",text:"hi"},
                              timeout:5000,expect:{visible:{text:"Ready"}}});
        const status = await browser.status(clicked.dialog.triggerRequestId);
        const page = await tab.read({format:"code",within:"fresh",maxChars:256});
        const dbl = await edit.dblclick({expect:{visible:{text:"Ready"}}});
        return [clicked.dialog,clicked.evidence.changed,clicked.expect.matched,status,
            page.content.text,dbl.evidence.trustedEvent,dbl.expect.matched];
    "#,
        &mut |id, tool, args| {
            if tool == "browser_status_lookup" {
                assert_eq!(args["requestId"], click_id);
                return results::text_result(f.relay.metadata(&click_id).unwrap());
            }
            let raw = match tool {
                "browser_find" => {
                    assert_eq!(args["query"]["strict"], true);
                    let state = args["query"]["state"].as_str().unwrap();
                    commands.push(state.to_owned());
                    matched()
                }
                "browser_act" => {
                    let action = &args["action"];
                    assert_eq!(action["ref"], "fresh");
                    commands.push(action["kind"].as_str().unwrap().to_owned());
                    let mut raw = act();
                    if action["kind"] == "click" {
                        assert_eq!(action["dialog"]["text"], "hi");
                        click_id = id.into();
                        raw["dialog"] = dialog();
                    } else {
                        assert_eq!(action["kind"], "dblclick");
                        assert!(action.get("dialog").is_none());
                        dbl_id = id.into();
                    }
                    raw
                }
                "browser_read" => {
                    commands.push("content".into());
                    assert_eq!(args["content"]["within"], "fresh");
                    let mut page = observation();
                    page["nodes"] = json!([]);
                    page["content"] = json!({"format":"code","text":"  🪐\n","offset":0});
                    page
                }
                _ => panic!("unexpected tool {tool}"),
            };
            call(&f, id, tool, args, raw, Arc::clone(&live))
        },
    )
    .unwrap();
    assert!(!run.failed, "{}", run.content);
    let report: Value =
        serde_json::from_str(run.content["content"][0]["text"].as_str().unwrap()).unwrap();
    let output: Value = serde_json::from_str(report["output"].as_str().unwrap()).unwrap();
    assert_eq!(
        commands,
        [
            "actionable",
            "click",
            "visible",
            "content",
            "actionable",
            "dblclick",
            "visible"
        ]
    );
    assert_eq!(output[0]["triggerRequestId"], click_id);
    assert_eq!(output[3]["dialog"], output[0]);
    assert_eq!(output[3]["evidence"]["trustedEvent"], true);
    assert!(!output[3].to_string().contains("fixture-visible"));
    for i in [1, 2, 5, 6] {
        assert_eq!(output[i], true);
    }
    assert_eq!(output[4], "  🪐\n");
    assert!(f.stream.receiver.try_recv().is_err());
    live.store(false, Ordering::SeqCst);
    assert_eq!(
        f.relay.metadata(&click_id).unwrap(),
        json!({"requestId":click_id,"status":"succeeded","resultRetained":false,"error":null})
    );
    assert!(f.relay.metadata(&dbl_id).unwrap().get("evidence").is_none());
}

#[test]
fn browser_joint_capabilities_batch_and_management_boundaries() {
    let f = fixture();
    {
        let state = f.relay.state.lock().unwrap();
        let caps =
            script_capabilities::for_tab(&state.devices["d"], &state.leases[&f.lease]).unwrap();
        for feature in [
            LOCATOR_V1,
            CLICK_DIALOG_V1,
            ACTION_EVIDENCE_V1,
            ERROR_DETAIL_V1,
            content::CAPABILITY,
            edit_actions::CAPABILITY,
        ] {
            assert!(caps.as_array().unwrap().contains(&json!(feature)), "{caps}");
        }
        assert!(!caps.to_string().contains("session-file-attachments-v1"));
    }
    let live = Arc::new(AtomicBool::new(true));
    let query = json!({"guestId":"g","title":"Read"});
    call(
        &f,
        "read",
        "browser_read",
        &query,
        observation(),
        live.clone(),
    );
    let args = json!({"guestId":"g","title":"Edit","snapshot":true,"actions":[
        {"kind":"press","key":"Home","ref":"fresh"},
        {"kind":"click","ref":"fresh","dialog":{"type":"prompt","response":"dismiss"}}]});
    let raw = json!({"kind":"tab.actBatch","steps":[{"status":"done","evidence":{"observed":true}},
        {"status":"done","dialog":dialog(),"evidence":{"trustedEvent":true}}],"snapshot":observation()});
    let schema = validator("browser", "providerResult").unwrap();
    assert!(schema.is_valid(&raw));
    assert!(schema.is_valid(&matched()));
    // A shortened accessible name does not omit the candidate.
    let mut shortened = matched();
    shortened["nodes"][0]["truncated"] = json!(true);
    assert!(schema.is_valid(&shortened));
    let query =
        json!({"locator":[{"by":"role","value":"button"}],"strict":true,"state":"actionable"});
    let projected = results::project_scoped(
        shortened.clone(),
        "tab.find",
        false,
        true,
        Some(&query),
        None,
    )
    .unwrap();
    let found: Value =
        serde_json::from_str(projected.content["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(found["nodes"][0]["truncated"], true);
    assert_eq!(found["truncated"], false);
    assert_eq!(found["match"]["matched"], true);
    assert!(found["match"].get("reason").is_none());
    shortened["truncated"] = json!(true);
    assert!(
        results::project_scoped(shortened, "tab.find", false, true, Some(&query), None).is_err()
    );
    let data = call(&f, "batch", "browser_act", &args, raw.clone(), live.clone());
    let body: Value = serde_json::from_str(data["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(body["steps"][1]["dialog"], dialog());
    assert_eq!(body["steps"][1]["evidence"]["trustedEvent"], true);
    assert_eq!(body["snapshot"]["nodes"][0]["checked"], false);
    let meta = f.relay.metadata("batch").unwrap();
    assert_eq!(meta["dialog"], dialog());
    assert!(
        validator("browser", "commandStatus")
            .unwrap()
            .is_valid(&meta),
        "{meta}"
    );
    let mut injected = raw;
    injected["snapshot"]["nodes"] = json!([]);
    injected["snapshot"]["content"] = json!({"format":"text","text":"x","offset":0});
    assert!(!schema.is_valid(&injected));
    assert!(f.stream.receiver.try_recv().is_err());
}

#[test]
fn browser_joint_partial_registration_does_not_enable_error_evidence_or_writes() {
    for caps in [
        vec![ERROR_DETAIL_V1],
        vec![ACTION_EVIDENCE_V1],
        vec![LOCATOR_V1],
    ] {
        let f = Fixture::with_capabilities(caps.into_iter().map(String::from).collect());
        {
            let state = f.relay.state.lock().unwrap();
            let tab = script_capabilities::for_tab(&state.devices["d"], &state.leases[&f.lease]);
            assert!(!json!(tab).to_string().contains(ERROR_DETAIL_V1));
            assert!(!script_capabilities::advertised(&Relay::new())["host"]
                .to_string()
                .contains("session-file-attachments-v1"));
        }
        for action in [
            json!({"kind":"click","ref":"fresh","dialog":{"type":"confirm","response":"accept"}}),
            json!({"kind":"dblclick","ref":"fresh"}),
        ] {
            let args = json!({"guestId":"g","title":"Edit","action":action});
            let input = AgentCommand {
                request_id: "edit".into(),
                tool: "browser_act".into(),
                arguments: args,
            };
            let a = f.admission("edit", operation(&input).unwrap());
            assert_eq!(
                f.relay.plan(&a.authority.agent, &input).err().unwrap().code,
                "unsupported_operation"
            );
        }
        assert!(f.stream.receiver.try_recv().is_err());
    }
}

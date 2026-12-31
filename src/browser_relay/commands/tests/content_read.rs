use super::*;
use crate::{
    agent_bus::mcp_browser,
    browser_relay::{agent_api, content, results, script},
    management::v2::schema_export::validator,
};

fn fixture() -> Fixture {
    Fixture::with_capabilities(vec![content::CAPABILITY.into()])
}

fn observe_tab(f: &Fixture, page_generation: u64, controller: TabController, availability: TabAvailability) {
    let sample = TabObservation {
        lease_id: f.lease.clone(),
        committed_url: None,
        pending_url: None,
        title: String::new(),
        page_generation,
        loading: false,
        controller,
        availability,
    };
    f.relay
        .heartbeat_observation(&f.binding(), Duration::from_secs(30), false, Some(vec![sample]))
        .unwrap();
}

fn read(query: Value) -> AgentCommand {
    let mut arguments = json!({"title":"Read","guestId":"g"});
    if !query.is_null() {
        arguments["content"] = query;
    }
    AgentCommand {
        request_id: "fixture".into(),
        tool: "browser_read".into(),
        arguments,
    }
}

fn plan(f: &Fixture, input: &AgentCommand) -> Result<Plan> {
    f.relay
        .plan(&f.admission("test", Value::Null).authority.agent, input)
}

fn snapshot() -> Value {
    json!({"kind":"tab.snapshot","pageGeneration":1,"snapshotId":1,
        "url":"https://example.test/article?private=yes","nodes":[],"truncated":false})
}

fn page(format: &str, text: &str, offset: u64, next: Option<&str>) -> Value {
    let mut raw = snapshot();
    raw["content"] = json!({"format":format,"text":text,"offset":offset});
    if let Some(token) = next {
        raw["content"]["nextCursor"] = json!(token);
        raw["truncated"] = json!(true);
    }
    raw
}

fn roundtrip(f: &Fixture, id: &str, args: &Value, raw: Value) -> Result<Value> {
    let input = AgentCommand {
        request_id: id.into(),
        tool: "browser_read".into(),
        arguments: args.clone(),
    };
    assert!(agent_api::read_only_wire(&input.tool, args));
    let op = plan(f, &input)?.operation;
    assert!(!has_side_effects(&op));
    f.relay.enqueue(f.admission(id, op.clone()))?;
    let frame = f.dispatch();
    assert_eq!(frame["operation"], op);
    assert_eq!(frame["leaseId"], f.lease);
    let result = f.result(&frame, "succeeded", Some(raw));
    assert!(!f.relay.accept_result(&f.binding(), id, result)?);
    let receipt = f.relay.receipt(id)?;
    if let Some(error) = receipt.code {
        return Err(error);
    }
    assert_eq!(receipt.status, Status::Succeeded);
    let body = receipt.content.unwrap();
    let output = mcp_browser::validate_result((*body.value).clone()).unwrap();
    f.relay.delivered(id);
    Ok(output)
}

#[test]
fn browser_content_negotiates_only_the_live_in_app_device_before_admission() {
    let input = read(json!({"format":"text"}));
    let old = Fixture::new();
    let missing =
        Fixture::with_capabilities(vec![TAB_OBSERVATION_V1.into(), "future.content".into()]);
    let fresh = fixture();
    for f in [&old, &missing, &fresh] {
        assert_eq!(
            plan(f, &read(Value::Null)).unwrap().operation,
            json!({"kind":"tab.snapshot"})
        );
    }
    for f in [&old, &missing] {
        assert_eq!(plan(f, &input).err().unwrap().code, "unsupported_operation");
        let op = operation(&input).unwrap();
        assert_eq!(
            f.relay
                .enqueue(f.admission("blocked", op))
                .unwrap_err()
                .code,
            "unsupported_operation"
        );
        assert!(f.stream.receiver.try_recv().is_err());
    }
    assert_eq!(
        plan(&fresh, &input).unwrap().operation,
        json!({"kind":"tab.snapshot","content":{"format":"text"}})
    );
    // An older host receives the old operation and must see the old result.
    let injected = page("text", "unexpected", 0, None);
    assert!(results::project(injected.clone(), "tab.snapshot").is_err());
    assert_eq!(
        roundtrip(
            &fresh,
            "unsolicited",
            &read(Value::Null).arguments,
            injected
        )
        .unwrap_err()
        .code,
        "invalid_result"
    );
    let mut state = fresh.relay.state.lock().unwrap();
    state.devices.get_mut("d").unwrap().registration.executor = "extension".into();
    drop(state);
    assert_eq!(
        plan(&fresh, &input).err().unwrap().code,
        "unsupported_operation"
    );
}

#[test]
fn browser_content_strict_model_wire_and_management_schemas() {
    let agent = validator("browser", "agentCommand").unwrap();
    let device = validator("browser", "operation").unwrap();
    let check = |query: Value, expected: bool| {
        let mut cmd = read(Value::Null);
        cmd.arguments["content"] = query.clone();
        assert_eq!(
            mcp_browser::validate_model_arguments(&cmd.tool, &cmd.arguments).is_ok(),
            expected,
            "{query}"
        );
        assert_eq!(cmd.validate().is_ok(), expected, "{query}");
        assert_eq!(
            agent.is_valid(
                &json!({"requestId":"r","tool":"browser_read","arguments":cmd.arguments})
            ),
            expected,
            "{query}"
        );
        assert_eq!(
            device.is_valid(&operation(&cmd).unwrap()),
            expected,
            "{query}"
        );
    };
    for query in [
        json!({"format":"text"}),
        json!({"format":"table","scope":"document","maxChars":256}),
        json!({"format":"code","within":"r:1","heading":"🪐".repeat(256),"maxChars":8192}),
        json!({"format":"json","cursor":".-:_".repeat(32),"scope":"main"}),
    ] {
        check(query, true);
    }
    for query in [
        Value::Null,
        json!({}),
        json!({"format":"html"}),
        json!({"format":"text","foo":1}),
        json!({"format":"code","within":"r1","scope":"main"}),
        json!({"format":"text","within":""}),
        json!({"format":"text","heading":""}),
        json!({"format":"text","heading":"🪐".repeat(257)}),
        json!({"format":"json","cursor":"a/b"}),
        json!({"format":"json","cursor":"a".repeat(129)}),
        json!({"format":"text","cursor":""}),
        json!({"format":"text","scope":null}),
        json!({"format":"text","maxChars":255}),
        json!({"format":"text","maxChars":8193}),
        json!({"format":"text","maxChars":300.5}),
    ] {
        check(query, false);
    }
}

#[test]
fn browser_content_projects_only_complete_bounded_pages() {
    let schema = validator("browser", "providerResult").unwrap();
    let query = json!({"format":"code","maxChars":256});
    let mut good = page("code", &"🪐".repeat(256), 0, Some(":next."));
    good["coverage"] = json!({"status":"partial","reason":"embedded_frames"});
    assert!(schema.is_valid(&good));
    let (out, _) = content::project_page(good.clone(), &query).unwrap();
    assert!(!out.replaces_refs && out.refs.is_empty());
    let body: Value =
        serde_json::from_str(out.content["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(body["content"], good["content"]);
    assert_eq!(body["url"], "https://example.test/article");
    assert_eq!(body["coverage"]["reason"], "embedded_frames");
    for (pointer, bad) in [
        ("/content/nextCursor", json!(null)),
        ("/content/nextCursor", json!("x".repeat(129))),
        ("/content/nextCursor", json!("a/b")),
        ("/content/text", json!("")),
        ("/content/offset", json!(-1)),
        ("/content/offset", json!(0.5)),
        ("/content/offset", json!(MAX_SEQUENCE + 1)),
        ("/content/text", json!("🪐".repeat(8193))),
        ("/content/format", json!("html")),
        ("/nodes", json!([{"ref":"r1","role":"text","name":"x"}])),
        ("/url", json!("cutex:settings")),
        ("/coverage", Value::Null),
        ("/coverage/reason", json!("any")),
        ("/truncated", json!(false)),
    ] {
        let mut raw = good.clone();
        *raw.pointer_mut(pointer).unwrap() = bad;
        assert!(!schema.is_valid(&raw), "{pointer}");
        assert!(content::project_page(raw, &query).is_err(), "{pointer}");
    }
    let mut extra = good;
    extra["content"]["secret"] = json!("hidden");
    assert!(!schema.is_valid(&extra));
    for bad in [
        extra,
        snapshot(),
        page("text", "mismatch", 0, None),
        page("code", &"a".repeat(257), 0, None),
    ] {
        assert!(content::project_page(bad, &query).is_err());
    }
    // A page is either intact, including every escaped byte, or rejected.
    let long = page("code", &"🪐".repeat(8192), 0, Some("second"));
    let (projection, _) = content::project_page(long.clone(), &json!({"format":"code"})).unwrap();
    let value: Value =
        serde_json::from_str(projection.content["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(value["content"], long["content"]);
    let examples = "curl http://localhost:3000/\ncurl 127.0.0.1:8080\ncurl http://[::1]:4000\n";
    let code = page("code", examples, 0, None);
    assert!(schema.is_valid(&code));
    let (projected, _) = content::project_page(code, &query).unwrap();
    let value: Value =
        serde_json::from_str(projected.content["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(value["content"]["text"], examples);
    // Control characters can fit the code-point limit but exceed the MCP
    // envelope once both JSON layers are escaped.
    let mut escaped = page("code", &"\0".repeat(8192), 0, Some("oversize"));
    escaped["url"] = json!(format!("cutex:service/{}", "\\".repeat(2500)));
    assert_eq!(
        content::project_page(escaped, &json!({"format":"code"})).err().unwrap().code,
        "message_too_large"
    );
}

#[test]
fn browser_content_pagination_preserves_refs_and_rejects_wrong_or_repeated_offsets() {
    let f = fixture();
    let first = json!({"format":"table","maxChars":256,"within":"r1","heading":"同名"});
    assert_eq!(
        plan(&f, &read(first.clone())).err().unwrap().code,
        "stale_ref"
    );
    let mut original = snapshot();
    original["nodes"] = json!([{"ref":"r1","role":"table","name":"表"}]);
    roundtrip(&f, "observe", &read(Value::Null).arguments, original).unwrap();
    let a = "列\t甲\n🪐\te\u{301}\n";
    let offset = a.chars().count() as u64;
    roundtrip(
        &f,
        "a",
        &read(first.clone()).arguments,
        page("table", a, 0, Some("n")),
    )
    .unwrap();
    let mut next = first;
    next["cursor"] = json!("n");
    for (field, value) in [
        ("heading", json!("不同")),
        ("format", json!("code")),
        ("maxChars", json!(512)),
    ] {
        let mut changed = next.clone();
        changed[field] = value;
        assert_eq!(plan(&f, &read(changed)).err().unwrap().code, "stale_ref");
    }
    let other = fixture();
    assert_eq!(
        plan(&other, &read(json!({"format":"table","cursor":"n"})))
            .err()
            .unwrap()
            .code,
        "stale_ref"
    );
    let args = read(next).arguments;
    for (id, wrong) in [("overlap", offset - 1), ("gap", offset + 1)] {
        assert_eq!(
            roundtrip(&f, id, &args, page("table", "乙", wrong, None))
                .unwrap_err()
                .code,
            "stale_ref"
        );
    }
    roundtrip(&f, "b", &args, page("table", "乙", offset, None)).unwrap();
    assert_eq!(
        roundtrip(&f, "repeat", &args, page("table", "乙", offset, None))
            .unwrap_err()
            .code,
        "stale_ref"
    );
    assert!(f.stream.receiver.try_recv().is_err());
    // Read delivery kept the original ref usable and no action was dispatched.
    let hover = json!({"kind":"tab.act","action":{"kind":"hover","ref":"r1"}});
    f.relay
        .enqueue(f.admission("hover", hover.clone()))
        .unwrap();
    assert_eq!(f.dispatch()["operation"], hover);
    assert!(f.stream.receiver.try_recv().is_err());
}

#[test]
fn browser_content_reissuing_an_outstanding_cursor_is_stale() {
    let f = fixture();
    let query = read(json!({"format":"text","heading":"Article"}));
    let first = page("text", "甲", 0, Some("repeatable"));
    roundtrip(&f, "first", &query.arguments, first.clone()).unwrap();

    // A deterministic provider can return the same token for an unchanged
    // first page. The current broker rejects duplicates even in this case.
    assert_eq!(
        roundtrip(&f, "identical", &query.arguments, first)
            .unwrap_err()
            .code,
        "stale_ref"
    );
    for (id, args, raw) in [
        ("different-text", query.arguments.clone(), page("text", "乙", 0, Some("repeatable"))),
        ("different-end", query.arguments.clone(), page("text", "甲乙", 0, Some("repeatable"))),
        ("different-query", read(json!({"format":"text","heading":"Other"})).arguments,
            page("text", "甲", 0, Some("repeatable"))),
    ] {
        assert_eq!(roundtrip(&f, id, &args, raw).unwrap_err().code, "stale_ref", "{id}");
    }
    let next = read(json!({"format":"text","heading":"Article","cursor":"repeatable"}));
    assert_eq!(
        roundtrip(&f, "self-loop", &next.arguments, page("text", "乙", 1, Some("repeatable")))
            .unwrap_err()
            .code,
        "stale_ref"
    );
    roundtrip(&f, "consume", &next.arguments, page("text", "乙", 1, None)).unwrap();
    assert_eq!(plan(&f, &next).err().unwrap().code, "stale_ref");
    assert!(f.stream.receiver.try_recv().is_err());
}

#[test]
fn browser_content_reread_uses_a_fresh_cursor_and_forgets_the_superseded_one() {
    let f = fixture();
    let first = read(json!({"format":"text","heading":"Article"}));
    let old_token = uuid::Uuid::new_v4().to_string();
    let fresh_token = uuid::Uuid::new_v4().to_string();
    for (id, token) in [("first", &old_token), ("reread", &fresh_token)] {
        let outcome = roundtrip(&f, id, &first.arguments, page("text", "甲", 0, Some(token)))
            .unwrap();
        let reply: Value = serde_json::from_str(outcome["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(reply["content"]["nextCursor"].as_str(), Some(token.as_str()));
    }

    // The desktop replaces the continuation when it rereads this position.
    let old = read(json!({"format":"text","heading":"Article","cursor":old_token}));
    let op = plan(&f, &old).unwrap().operation;
    f.relay.enqueue(f.admission("superseded", op)).unwrap();
    let frame = f.dispatch();
    let mut reply = f.result(&frame, "failed", None);
    reply.error = Some(DeviceError { code: "stale_ref".into(), detail: None });
    f.relay.accept_result(&f.binding(), "superseded", reply).unwrap();
    assert!(f.relay.receipt("superseded").unwrap().content.is_none());
    assert_eq!(plan(&f, &old).err().unwrap().code, "stale_ref");

    let next = read(json!({"format":"text","heading":"Article","cursor":fresh_token}));
    roundtrip(&f, "continue-fresh", &next.arguments, page("text", "乙", 1, None)).unwrap();
    assert_eq!(plan(&f, &next).err().unwrap().code, "stale_ref");
    assert!(f.stream.receiver.try_recv().is_err());
}

#[test]
fn browser_content_script_reads_one_page_per_call_and_parses_complete_json() {
    if script::node().is_none() {
        eprintln!("no supported Node: content kernel test skipped");
        return;
    }
    struct Session(String);
    impl Drop for Session {
        fn drop(&mut self) {
            script::reset_for_test(&self.0);
        }
    }
    let session = Session(format!("cutex.content-{}", uuid::Uuid::new_v4()));
    let f = fixture();
    let first = r#"{"value":"🪐界"#;
    let end = r#"e\u0301"}"#;
    let mut calls = 0;
    let mut wire = |id: &str, tool: &str, args: &Value| {
        calls += 1;
        assert_eq!(tool, "browser_read");
        let raw = match calls {
            1 => {
                assert_eq!(args, &json!({"guestId":"g","title":"Plain"}));
                snapshot()
            }
            2 => {
                assert_eq!(
                    args["content"],
                    json!({"format":"json","heading":"Private","maxChars":256})
                );
                page("json", first, 0, Some("cursor-1"))
            }
            3 => {
                assert_eq!(args["content"]["cursor"], "cursor-1");
                page("json", end, first.chars().count() as u64, None)
            }
            4 => return mcp_browser::failure("unsupported_operation"),
            5 => return mcp_browser::tag_request(mcp_browser::failure("stale_ref"), id),
            _ => panic!("extra read or replay"),
        };
        roundtrip(&f, id, args, raw).unwrap()
    };
    let result = script::run(&session.0,"pages","Read",r#"
        const t = browser.tab('g');
        const plain = await t.read({title:'Plain'});
        const q = {format:'json', heading:'Private', maxChars:256};
        const a = await t.read(q);
        const b = await t.read({...q,cursor:a.content.nextCursor});
        const codes = [];
        for (const bad of [{format:'text', extra:true},{format:'code'}]) {
          try { await t.read(bad); } catch (e) { codes.push([e.code,e.requestId??null,e.hint??null]); }
        }
        return [plain.nodes, a.truncated, b.truncated, b.content.offset,
          JSON.parse(a.content.text+b.content.text), codes];
    "#,&mut wire).unwrap();
    assert!(!result.failed, "{}", result.content);
    let report: Value =
        serde_json::from_str(result.content["content"][0]["text"].as_str().unwrap()).unwrap();
    let output: Value = serde_json::from_str(report["output"].as_str().unwrap()).unwrap();
    assert_eq!(output[0], json!([]));
    assert_eq!(output[1], true);
    assert_eq!(output[2], false);
    assert_eq!(output[3], first.chars().count());
    assert_eq!(output[4]["value"], "🪐界e\u{301}");
    assert_eq!(output[5][0], json!(["invalid_request", null, null]));
    assert_eq!(output[5][1][0], "unsupported_operation");
    assert!(output[5][1][2]
        .as_str()
        .unwrap()
        .contains(content::CAPABILITY));
    assert!(!report["steps"].to_string().contains("Private"));
    assert_eq!(report["steps"][1]["kind"], "json");
    let stale = script::run(
        &session.0,
        "changed",
        "Read",
        "return await browser.tab('g').read({format:'code'})",
        &mut wire,
    )
    .unwrap();
    assert!(stale.failed);
    let report: Value =
        serde_json::from_str(stale.content["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(report["error"]["code"], "stale_ref");
    assert_eq!(
        report["error"]["requestId"],
        mcp_browser::step_request("changed", "script-step-1")
    );
    assert_eq!(calls, 5);
    let oversized = script::run(
        &session.0,
        "large",
        "Read",
        r#"
        const page = await browser.tab("g").read({format:"code"});
        return {nextCursor:page.content.nextCursor, body:page.content.text.repeat(16)};
    "#,
        &mut |id, tool, args| {
            assert_eq!(tool, "browser_read");
            roundtrip(
                &f,
                id,
                args,
                page("code", &"🪐".repeat(8192), 0, Some("do-not-expose")),
            )
            .unwrap()
        },
    )
    .unwrap();
    let report: Value =
        serde_json::from_str(oversized.content["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(report["truncated"], true);
    assert!(!report["output"].as_str().unwrap().contains("do-not-expose"));
    assert!(f.stream.receiver.try_recv().is_err());
}

#[test]
fn browser_content_script_drops_truncated_cached_pages_until_reset() {
    if script::node().is_none() {
        eprintln!("no supported Node: content kernel test skipped");
        return;
    }
    struct Session(String);
    impl Drop for Session {
        fn drop(&mut self) {
            script::reset_for_test(&self.0);
        }
    }
    let session = Session(format!("cutex.content-output-{}", uuid::Uuid::new_v4()));
    let f = fixture();
    let mut reads = 0;
    let stored = script::run(&session.0, "store", "Read", r#"
        const t = browser.tab('g');
        state.pages = [];
        let cursor;
        for (let i = 0; i < 3; i++) {
          const {content} = await t.read({format:'text', cursor});
          cursor = content.nextCursor;
          state.pages.push({nextCursor:cursor, offset:content.offset, text:content.text});
        }
    "#, &mut |id, tool, args| {
        assert_eq!(tool, "browser_read");
        let expected = (reads > 0).then(|| format!("cursor-{reads}"));
        assert_eq!(args["content"]["cursor"].as_str(), expected.as_deref());
        reads += 1;
        let next = format!("cursor-{reads}");
        let raw = page("text", &"汉".repeat(8192), (reads - 1) * 8192, Some(&next));
        roundtrip(&f, id, args, raw).unwrap()
    }).unwrap();
    assert!(!stored.failed);
    let report = |run: &script::RunResult| -> Value {
        serde_json::from_str(run.content["content"][0]["text"].as_str().unwrap()).unwrap()
    };
    assert_eq!(report(&stored)["output"], "");
    assert_eq!(reads, 3);

    let mut no_wire = |_: &str, _: &str, _: &Value| -> Value { panic!("cached output read the page again") };
    let small = script::run(&session.0, "small", "Output", "return state.pages[0].nextCursor", &mut no_wire).unwrap();
    assert_eq!(report(&small)["output"], "cursor-1");
    for (id, code) in [
        ("kernel-limit", "return state.pages"),
        ("envelope-limit", "return state.pages[2].nextCursor + String.fromCharCode(92).repeat(24000)"),
    ] {
        let run = script::run(&session.0, id, "Output", code, &mut no_wire).unwrap();
        assert!(!run.failed);
        let report = report(&run);
        assert_eq!(report["kernel"]["fresh"], false);
        assert_eq!(report["steps"], json!([]));
        assert_eq!(report["truncated"], true);
        let output = report["output"].as_str().unwrap();
        assert!(output.contains("Content output exceeded the script budget"), "{id}");
        assert!(!output.contains("cursor-") && !output.contains('汉'), "{id}");
    }
    script::reset_for_test(&session.0);
    let reset = script::run(&session.0, "fresh", "Output", "return 'ordinary:' + '汉'.repeat(24000)", &mut no_wire).unwrap();
    let report = report(&reset);
    assert_eq!(report["kernel"]["fresh"], true);
    assert_eq!(report["truncated"], true);
    assert!(report["output"].as_str().unwrap().starts_with("ordinary:"));
    assert!(f.stream.receiver.try_recv().is_err());
}

#[test]
fn browser_content_rechecks_pause_revocation_and_competing_pages() {
    let f = Fixture::with_capabilities(vec![content::CAPABILITY.into(), TAB_OBSERVATION_V1.into()]);
    let request = read(json!({"format":"text"}));
    let op = plan(&f, &request).unwrap().operation;
    f.relay.enqueue(f.admission("pending", op.clone())).unwrap();
    let marker = f.stream.receiver.recv().unwrap();
    let observe = |controller, availability| observe_tab(&f, 1, controller, availability);
    observe(TabController::Owner, TabAvailability::Paused);
    assert!(f
        .relay
        .prepare_frame(&f.binding(), &marker)
        .unwrap()
        .is_none());
    let receipt = f.relay.receipt("pending").unwrap();
    assert!(!receipt.dispatched);
    assert_eq!(receipt.code.unwrap().code, "owner_paused");
    observe(TabController::Agent, TabAvailability::Background);
    f.relay.enqueue(f.admission("pause-after-dispatch", op.clone())).unwrap();
    let frame = f.dispatch();
    observe(TabController::Owner, TabAvailability::Paused);
    let reply = f.result(&frame, "succeeded", Some(page("text", "blocked", 0, Some("blocked"))));
    f.relay.accept_result(&f.binding(), "pause-after-dispatch", reply).unwrap();
    let paused = f.relay.receipt("pause-after-dispatch").unwrap();
    assert_eq!(paused.code.unwrap().code, "owner_paused");
    assert!(paused.content.is_none());
    observe(TabController::Agent, TabAvailability::Background);
    assert_eq!(plan(&f, &read(json!({"format":"text","cursor":"blocked"}))).err().unwrap().code, "stale_ref");
    roundtrip(
        &f,
        "start",
        &request.arguments,
        page("text", "🌱", 0, Some("token")),
    )
    .unwrap();
    let next = read(json!({"format":"text","cursor":"token"}));
    let op = plan(&f, &next).unwrap().operation;
    let frames = ["a", "b"].map(|id| {
        f.relay.enqueue(f.admission(id, op.clone())).unwrap();
        f.dispatch()
    });
    for (frame, id) in frames.iter().zip(["a", "b"]) {
        let raw = page("text", "二", 1, None);
        f.relay
            .accept_result(&f.binding(), id, f.result(frame, "succeeded", Some(raw)))
            .unwrap();
    }
    assert_eq!(f.relay.receipt("a").unwrap().status, Status::Succeeded);
    let b = f.relay.receipt("b").unwrap();
    assert_eq!(b.code.unwrap().code, "stale_ref");
    assert!(b.content.is_none());
    let op = plan(&f, &request).unwrap().operation;
    f.relay.enqueue(f.admission("late", op)).unwrap();
    let frame = f.dispatch();
    f.relay.owner_revoke(&f.binding(), &f.lease).unwrap();
    let late = f.result(&frame, "succeeded", Some(page("text", "discard", 0, None)));
    assert!(f.relay.accept_result(&f.binding(), "late", late).unwrap());
    assert!(f.relay.receipt("late").unwrap().content.is_none());
    assert!(plan(&f, &request).is_err());
}

#[test]
fn browser_content_rejects_late_page_older_than_tab_observation() {
    let f = Fixture::with_capabilities(vec![content::CAPABILITY.into(), TAB_OBSERVATION_V1.into()]);
    roundtrip(&f, "observe", &read(Value::Null).arguments, snapshot()).unwrap();

    let request = read(json!({"format":"text"}));
    let op = plan(&f, &request).unwrap().operation;
    f.relay.enqueue(f.admission("late-old-page", op)).unwrap();
    let frame = f.dispatch();
    observe_tab(&f, 2, TabController::Agent, TabAvailability::Background);
    let old_page = page("text", "old", 0, Some("old-cursor"));
    let reply = f.result(&frame, "succeeded", Some(old_page));
    assert!(!f.relay.accept_result(&f.binding(), "late-old-page", reply).unwrap());
    let late = f.relay.receipt("late-old-page").unwrap();
    assert_eq!(late.status, Status::Failed);
    assert_eq!(late.code.unwrap().code, "stale_ref");
    assert!(late.content.is_none());

    let mut current = page("text", "new", 0, Some("new-cursor"));
    current["pageGeneration"] = json!(2);
    roundtrip(&f, "current-page", &request.arguments, current).unwrap();
    assert_eq!(plan(&f, &read(json!({"format":"text","cursor":"old-cursor"}))).err().unwrap().code, "stale_ref");
    assert!(plan(&f, &read(json!({"format":"text","cursor":"new-cursor"}))).is_ok());
}

#[test]
fn browser_content_accepted_page_consumes_cursor_and_revocation_discards_pending_body() {
    let f = fixture();
    let first = read(json!({"format":"text"}));
    roundtrip(&f, "first", &first.arguments, page("text", "a", 0, Some("one"))).unwrap();
    let continuation = read(json!({"format":"text","cursor":"one"}));
    let op = plan(&f, &continuation).unwrap().operation;
    f.relay.enqueue(f.admission("pending-delivery", op)).unwrap();
    let frame = f.dispatch();
    let next = f.result(&frame, "succeeded", Some(page("text", "b", 1, Some("two"))));
    assert!(!f.relay.accept_result(&f.binding(), "pending-delivery", next).unwrap());
    assert_eq!(plan(&f, &continuation).err().unwrap().code, "stale_ref");
    assert_eq!(f.relay.metadata("pending-delivery").unwrap()["resultRetained"], true);
    f.relay.owner_revoke(&f.binding(), &f.lease).unwrap();
    assert!(f.relay.receipt("pending-delivery").unwrap().content.is_none());
    assert!(plan(&f, &read(json!({"format":"text","cursor":"two"}))).is_err());
}

#[test]
fn browser_content_document_transition_invalidates_old_cursors_and_refs() {
    let f = fixture();
    let mut observed = snapshot();
    observed["nodes"] = json!([{"ref":"r1","role":"heading","name":"Title"}]);
    roundtrip(&f, "snapshot", &read(Value::Null).arguments, observed).unwrap();
    let request = read(json!({"format":"code"}));
    roundtrip(
        &f,
        "a",
        &request.arguments,
        page("code", "  one\n", 0, Some("a")),
    )
    .unwrap();
    let mut changed = page("code", "  two\n", 0, Some("b"));
    changed["pageGeneration"] = json!(2);
    roundtrip(&f, "b", &request.arguments, changed).unwrap();
    for query in [
        json!({"format":"code","cursor":"a"}),
        json!({"format":"code","within":"r1"}),
    ] {
        assert_eq!(plan(&f, &read(query)).err().unwrap().code, "stale_ref");
    }
    let continuation = read(json!({"format":"code","cursor":"b"}));
    let op = plan(&f, &continuation).unwrap().operation;
    f.relay.enqueue(f.admission("changed", op)).unwrap();
    let frame = f.dispatch();
    let mut failed = f.result(&frame, "failed", None);
    failed.error = Some(DeviceError {
        code: "stale_ref".into(),
        detail: None,
    });
    f.relay
        .accept_result(&f.binding(), "changed", failed)
        .unwrap();
    let receipt = f.relay.receipt("changed").unwrap();
    assert_eq!(receipt.code.unwrap().code, "stale_ref");
    assert!(receipt.content.is_none());
    assert_eq!(plan(&f, &continuation).err().unwrap().code, "stale_ref");
    assert!(f.stream.receiver.try_recv().is_err());
}

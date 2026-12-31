#[test]
fn browser_locator_files_use_one_fresh_ref_and_never_replay_selection() {
    let Some(_node) = node_fixture() else { return; };
    let session = format!("locator-files-{}", uuid::Uuid::new_v4());
    let mut reads = 0;
    let mut writes = Vec::new();
    let result = run(&session, "files", "Task files", r#"
        const tab = browser.tab("g", {title:"Pinned tab"});
        const input = tab.playwright.locator("form").getByLabel("Upload");
        const errors = [];
        const attempt = async (files, options) => {
            try { return (await input.setFiles(files, options)).selected; }
            catch (e) { errors.push(e.code); }
        };
        const files = ["cutex:file/example"];
        const pending = attempt(files, {checkOnly:true, timeout:5000});
        files[0] = "cutex:file/unrelated";
        tab.guestId = "wrong";
        tab.title = "Wrong";
        const check = await pending;
        tab.guestId = "g";
        await attempt(["cutex:file/example"], {title:"Select"});
        await attempt(["cutex:file/example"]);
        await attempt(["cutex:file/example"], {timeout:500});
        await attempt(["cutex:file/same","cutex:file/same"]);
        await attempt(["cutex:file/example"], {checkOnly:"true"});
        return {check, errors};
    "#, &mut |id, tool, args| {
        assert_eq!(args["guestId"], "g");
        if tool == "browser_find" {
            reads += 1;
            assert_eq!(args["query"]["state"], "enabled");
            assert_eq!(args["query"]["strict"], true);
            assert_eq!(args["query"]["locator"], json!([{"by":"css","value":"form"},{"by":"label","value":"Upload"}]));
            if reads == 3 {
                return text_content(&json!({"match":{"count":2,"matched":false,"reason":"ambiguous"},"nodes":[{"ref":"a"},{"ref":"b"}]}));
            }
            if reads == 4 {
                std::thread::sleep(Duration::from_millis(550));
            }
            return text_content(&json!({"match":{"count":1,"matched":true,"enabled":true,"visible":false},"nodes":[{"ref":format!("r{reads}")}]}));
        }
        assert_eq!(tool, "browser_files");
        assert_eq!(args["mode"], "set");
        assert_eq!(args["ref"], format!("r{reads}"));
        assert_eq!(args["fileRefs"], json!(["cutex:file/example"]));
        writes.push(id.to_owned());
        if writes.len() == 1 {
            assert_eq!(args["title"], "Pinned tab");
            assert_eq!(args["checkOnly"], true);
            text_content(&json!({"kind":"tab.files","mode":"set","multiple":false,"count":1,"selected":false}))
        } else {
            assert_eq!(writes.len(), 2);
            assert_eq!(args["title"], "Select");
            assert!(args.get("checkOnly").is_none());
            crate::agent_bus::mcp_browser::tag_request(crate::agent_bus::mcp_browser::failure("outcome_unknown"), id)
        }
    }).unwrap();
    let report = body(&result);
    assert_eq!(report["ok"], true, "{report}");
    assert_eq!(reads, 4, "{report}");
    assert_eq!(writes.len(), 2);
    assert_eq!(report["steps"][3]["requestId"], writes[1]);
    assert!(result.outcome_unknown);
    let out: Value = serde_json::from_str(report["output"].as_str().unwrap()).unwrap();
    assert_eq!(out, json!({"check":false,"errors":["outcome_unknown","locator_not_matched","deadline_exceeded","invalid_request","invalid_request"]}));
    reset(&session);
}

#[test]
fn browser_locator_lazy_scope_one_write_and_independent_expect() {
    let Some(_node) = node_fixture() else { return; };
    let session = format!("locator-{}", uuid::Uuid::new_v4());
    let mut calls = Vec::new();
    let result = run(
        &session,
        "req",
        "Page",
        r#"
        const tab=browser.tab("g");
        const row=tab.playwright.getByRole("row").filter({hasText:"Pine"}).nth(1);
        state.target=row.getByRole("button",{name:"Save",exact:true});
        return "lazy";
    "#,
        &mut |_, _, _| panic!("a lazy locator must not query"),
    )
    .unwrap();
    assert_eq!(body(&result)["ok"], true);
    let result=run(&session,"req2","Page",r#"
        return await state.target.click({timeout:5000,expect:{visible:{text:"Saved",exact:true}}});
    "#,&mut |id,tool,args|{
        calls.push((id.to_owned(),tool.to_owned(),args.clone()));
        match tool {
            "browser_find" if args["query"]["state"]=="actionable" => text_content(&json!({"nodes":[{"ref":"r2"}],"match":{"count":1,"matched":true,"elapsedMs":21}})),
            "browser_act" => text_content(&json!({"kind":"tab.act","pageGeneration":1})),
            "browser_find" => text_content(&json!({"nodes":[],"match":{"count":0,"matched":false,"elapsedMs":50,"reason":"not_found"}})),
            _=>panic!("{tool}")
        }
    }).unwrap();
    let b = body(&result);
    assert_eq!(b["ok"], true, "{b}");
    assert_eq!(calls.len(), 3);
    assert_eq!(
        calls[0].2["query"]["locator"],
        json!([{"by":"role","value":"row","hasText":"Pine","nth":1},{"by":"role","value":"button","name":"Save","exact":true}])
    );
    assert_eq!(calls[0].2["query"]["strict"], true);
    assert_eq!(calls[1].2["action"], json!({"kind":"click","ref":"r2"}));
    assert_eq!(
        calls[2].2["query"]["locator"],
        json!([{"by":"text","value":"Saved","exact":true}])
    );
    assert!(
        calls[2].2["query"]["timeoutMs"].as_u64().unwrap()
            <= calls[0].2["query"]["timeoutMs"].as_u64().unwrap()
    );
    assert_eq!(b["steps"][1]["requestId"], calls[1].0);
    assert_eq!(b["steps"][1]["expect"]["reason"], "not_found");
    assert!(b["steps"][0].get("requestId").is_none() && b["steps"][2].get("requestId").is_none());
    let out: Value = serde_json::from_str(b["output"].as_str().unwrap()).unwrap();
    assert_eq!(out["kind"], "tab.act");
    assert_eq!(out["expect"]["matched"], false);
    reset(&session);
}

#[test]
fn browser_locator_no_guess_no_fallback_no_replay() {
    let Some(_node) = node_fixture() else { return; };
    let session = format!("locator-{}", uuid::Uuid::new_v4());
    let mut attempts = Vec::new();
    let mut reads = 0;
    let result=run(&session,"test","Write",r#"
        const t=browser.tab("g").playwright.getByLabel("Name");
        const errors=[];
        for (let i=0;i<10;i++) {
          try { const r=await t.fill("A",{timeout:i===5?100:6000,expect:{visible:{role:"status"}}}); errors.push(r.expectError?.code); }
          catch(e){errors.push(e.code); }
        }
        for (const bad of [{dialog:{}},{timeout:0},{expect:{visible:{role:"button",text:"x"}}}]) {
          try { await t.click(bad) } catch(e) { errors.push(e.code) }
        }
        return errors;
    "#,&mut |id,tool,args|{
        if tool=="browser_act" {
            attempts.push(id.to_owned());
            assert_eq!(args["action"],json!({"kind":"fill","ref":"one","text":"A"}));
            return match attempts.len() {
                1=>refusal("stale_ref"),2=>refusal("lease_revoked"),
                3=>crate::agent_bus::mcp_browser::tag_request(crate::agent_bus::mcp_browser::failure("outcome_unknown"),id),
                4=>text_content(&json!({"kind":"tab.act","pageGeneration":3})),
                _=>panic!("duplicate input")
            }
        }
        assert_eq!(tool,"browser_find");
        if args["query"]["state"]=="visible" {return refusal("lease_revoked");}
        reads+=1;
        let m=match reads {
            1=>json!({"count":2,"matched":false,"reason":"ambiguous"}),
            2=>json!({"count":1,"matched":false,"reason":"covered"}),
            3=>json!({"count":101,"matched":false,"reason":"limit"}),
            4=>json!({"count":1,"matched":false,"reason":"unstable"}),
            5=>return refusal("unsupported_operation"),
            _=>json!({"count":1,"matched":true}),
        };
        if reads==6 {std::thread::sleep(Duration::from_millis(120));}
        text_content(&json!({"match":m,"nodes":[{"ref":"one"}]}))
    }).unwrap();
    let b = body(&result);
    assert_eq!(b["ok"], true, "{b}");
    assert_eq!(reads, 10, "{b}");
    assert_eq!(attempts.len(), 4);
    let out: Value = serde_json::from_str(b["output"].as_str().unwrap()).unwrap();
    assert_eq!(
        out,
        json!([
            "locator_not_matched",
            "locator_not_matched",
            "locator_not_matched",
            "locator_not_matched",
            "unsupported_operation",
            "deadline_exceeded",
            "stale_ref",
            "lease_revoked",
            "outcome_unknown",
            "lease_revoked",
            "invalid_request",
            "invalid_request",
            "invalid_request"
        ])
    );
    assert!(b["steps"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s["requestId"] == attempts[2] && s["error"] == "outcome_unknown"));
    reset(&session);
}

#[test]
fn browser_locator_old_and_new_handles_and_states() {
    let Some(_node) = node_fixture() else { return; };
    let session = format!("locator-{}", uuid::Uuid::new_v4());
    let mut navigation = Vec::new();
    let result=run(&session,"handles","Page",r#"
        const old=await browser.open("about:blank",{title:"Old label"});
        const blank=await browser.tabs.new();
        const a=await blank.goto("http://localhost/a");
        const page=await browser.tabs.new("http://localhost/b",{title:"New label"});
        const p=(await browser.tabs.get("g")).playwright;
        await p.waitForURL("http://localhost/b");
        await p.waitForLoadState();
        const x=p.locator("ul.items").getByPlaceholder("Search").last();
        return [old.title,old.opened.kind,Array.isArray(await browser.list()),a.kind,page.opened.kind,
          await page.title(),await page.url(),await browser.tabs.selected(),(await browser.capabilities(page)).capabilities,(await browser.capabilities()).host,
          (await p.domSnapshot()).kind,await x.count(),await x.isVisible(),await x.isEnabled(),await x.innerText(),
          (await x.waitFor({state:"hidden"})).matched,(await x.waitFor({state:"detached"})).matched];
    "#,&mut |_,tool,args|{
        text_content(&match tool {
            "browser_open"=> { navigation.push(args["url"].clone());json!({"kind":"tabs.open","tab":{"guestId":"g"}}) },
            "browser_navigate"=> {navigation.push(args["url"].clone());json!({"kind":"tab.navigate"})},
            "browser_list"=>json!([{"guestId":"g","title":"B","url":"http://localhost/b","capabilities":["browser-locator-v1"]}]),
            "browser_act"=>{assert_eq!(args["action"]["kind"],"wait");json!({"kind":"tab.act"})},
            "browser_read"=>json!({"kind":"tab.snapshot"}),
            "browser_find" if args["query"].get("state").is_some()=>json!({"match":{"count":0,"matched":true,"elapsedMs":5}}),
            "browser_find"=>json!({"match":{"count":1,"matched":true,"elapsedMs":0,"visible":true,"enabled":false,"text":"Search"}}),
            _=>panic!("{tool}")
        })
    }).unwrap();
    let b = body(&result);
    assert_eq!(b["ok"], true, "{b}");
    let out: Value = serde_json::from_str(b["output"].as_str().unwrap()).unwrap();
    assert_eq!(
        out,
        json!([
            "Old label",
            "tabs.open",
            true,
            "tab.navigate",
            "tabs.open",
            "B",
            "http://localhost/b",
            null,
            ["browser-locator-v1"],
            ["browser-action-evidence-v1", "browser-error-detail-v1", "browser-locator-v1", "browser-click-dialog-v1",
                "browser-content-read-v1", "browser-edit-actions-v1", "browser-task-files-v1",
                "browser-task-files-transfer-deadline-v1"],
            "tab.snapshot",
            1,
            true,
            false,
            "Search",
            true,
            true
        ])
    );
    assert_eq!(
        json!(navigation),
        json!([
            "about:blank",
            "about:blank",
            "http://localhost/a",
            "http://localhost/b"
        ])
    );
    reset(&session);
}

#[test]
fn browser_locator_all_inputs_consume_exactly_one_new_ref() {
    let Some(_node) = node_fixture() else { return; };
    let session = format!("locator-{}", uuid::Uuid::new_v4());
    let mut reads = 0;
    let mut inputs = Vec::new();
    let result=run(&session,"actions","Inputs",r#"
        const l=browser.tab("g").playwright.locator("[data-testid='item']").first();
        await l.press("Enter");
        await l.check(); await l.uncheck(); await l.setChecked(false);
        await l.selectOption({label:"A"}); await l.selectOption(["b","c"]);
        await l.hover();
    "#,&mut |_,tool,args|{
        match tool {
            "browser_find"=>{
                assert_eq!(args["query"]["state"],"actionable");
                assert_eq!(args["query"]["strict"],true);
                assert_eq!(reads,inputs.len());
                reads+=1;
                text_content(&json!({"match":{"count":1,"matched":true,"elapsedMs":0},"nodes":[{"ref":format!("item{reads}")}]}))
            }
            "browser_act"=>{
                assert_eq!(args["action"]["ref"],format!("item{reads}"));
                inputs.push(args["action"].clone());
                text_content(&json!({"kind":"tab.act","pageGeneration":1}))
            }
            _=>panic!("{tool}")
        }
    }).unwrap();
    let b = body(&result);
    assert_eq!(b["ok"], true, "{b}");
    assert_eq!(
        inputs
            .iter()
            .map(|a| a["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["press", "check", "uncheck", "uncheck", "select", "select", "hover"]
    );
    assert_eq!(inputs[4]["by"], "label");
    assert_eq!(inputs[5]["values"], json!(["b", "c"]));
    assert_eq!(reads, inputs.len());
    reset(&session);
}

#[test]
fn browser_locator_expect_summary_keeps_only_match_state() {
    let Some(_node) = node_fixture() else { return; };
    let session = format!("locator-{}", uuid::Uuid::new_v4());
    let mut writes = 0;
    let run = run(&session, "expect", "Save", r#"
        const submit = browser.tab("g").playwright.getByRole("button");
        const options = {expect:{visible:{text:"Saved"}}};
        return await submit.click(options);
    "#, &mut |_, tool, args| {
        match tool {
            "browser_find" if args["query"]["state"] == "actionable" => text_content(&json!({
                "nodes":[{"ref":"r"}],"match":{"count":1,"matched":true,"elapsedMs":2}
            })),
            "browser_act" => {
                writes += 1;
                text_content(&json!({"kind":"tab.act","pageGeneration":1}))
            }
            "browser_find" => text_content(&json!({
                "nodes":[{"ref":"saved"}],
                "match":{"count":1,"matched":false,"elapsedMs":5,"visible":true,"reason":"covered",
                    "text":"private page text","blocker":{"role":"dialog","name":"private blocker name"}}
            })),
            _ => panic!("unexpected tool {tool}")
        }
    }).unwrap();
    let b = body(&run);
    assert_eq!(b["ok"], true, "{b}");
    assert_eq!(writes, 1);
    assert_eq!(b["steps"][1]["expect"], json!({
        "count":1,"matched":false,"elapsedMs":5,"visible":true,"reason":"covered"
    }));
    assert!(!b["steps"].to_string().contains("private"));
    let output: Value = serde_json::from_str(b["output"].as_str().unwrap()).unwrap();
    assert_eq!(output["expect"]["text"], "private page text");
    assert_eq!(output["expect"]["blocker"]["name"], "private blocker name");
    reset(&session);
}

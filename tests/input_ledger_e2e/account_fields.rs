//! A private Native session with the current Bus and optionally a pinned
//! predecessor cutex-mcp. No credentials, account store or inference required.
use super::*;

fn catalog(app: &World) -> Vec<Value> {
    let agent = &app.agents[0];
    let tools =
        app.daemon
            .mcp_catalog_as_agent(&agent.runtime_agent_id, app.sid(0), &agent.fake.thread);
    tools.as_array().expect("tools/list").clone()
}

fn listed<'a>(tools: &'a [Value], name: &str) -> &'a Value {
    tools.iter().find(|t| t["name"] == name).unwrap_or_else(|| {
        panic!(
            "missing {name} in {:?}",
            tools.iter().map(|t| &t["name"]).collect::<Vec<_>>()
        )
    })
}

fn accounts(previous: Option<PathBuf>) {
    let old = previous.is_some();
    let spelling = if old { "profile" } else { "account" };
    let mut app = world("account-mcp", None);
    let project = "account-fixture";
    project_member(&app, project);
    request(
        &app.daemon,
        "POST",
        "/v2/agent-management/project-mutations",
        Some(&json!({
            "schema":"cutex/human-management-project-mutation/v1", "action_id":"account-assign",
            "project_id":project, "operation":{"kind":"assign_director","cutex_session_id":app.sid(0)},
        })),
    );
    app.daemon.options.mcp_executable = previous.clone();
    let tools = catalog(&app);
    listed(&tools, &format!("{spelling}_list"));
    assert!(listed(&tools, "agent_create")["inputSchema"]["properties"][spelling].is_object());
    assert!(
        listed(&tools, "member_replace")["inputSchema"]["properties"]["successor"]["properties"]
            [spelling]
            .is_object()
    );
    assert!(
        listed(&tools, "workflow_start")["inputSchema"]["properties"]
            [format!("default_{spelling}")]
        .is_object()
    );
    let call = |name: &str| {
        // r335 offered only a host-wide quota read. r336 introduced projectId.
        let args = if old {
            json!({})
        } else {
            json!({"projectId":project})
        };
        let value = app.mcp_as_agent(0, name, args).unwrap();
        assert_eq!(value["ok"], true, "{name}: {value}");
        assert!(value["result"]["data"].is_array(), "{name}: {value}");
        if !old {
            assert_eq!(value["result"]["projectId"], project, "{name}: {value}");
        }
        println!("Native catalog {spelling}: {name} -> {value}");
    };
    call("profile_list");
    if !old {
        call("account_list");
    }
    let mut failures = Vec::new();
    for field in if old {
        &["profile"][..]
    } else {
        &["account", "profile"][..]
    } {
        // A nonexistent fixture account exercises resolution without launching
        // a member. Retrying the same action must not report a digest conflict.
        let body = json!({"action_id":"fixture-account-retry","name":"fixture-helper",
            (*field):"no-such-fixture-account"});
        let value = app.mcp_as_agent(0, "agent_create", body).unwrap();
        println!("Native catalog {spelling}: agent_create {field} -> {value}");
        assert_eq!(
            value["result"]["outcome"]["code"],
            format!("unknown_{spelling}"),
            "{value}"
        );
        assert_eq!(value["result"]["outcome"]["status"], "no_write", "{value}");
        failures.push(value);
    }
    assert_eq!(failures.first(), failures.last());
    app.finish(LOOSE);

    let mut pa = world("account-pa", None);
    let id = pa_seed_with_tier(&pa, "Account Fixture", &pa_instance(&pa), true);
    let assistant = request(
        &pa.daemon,
        "GET",
        &format!("/v2/personal-assistants/{id}"),
        None,
    );
    project_member(
        &pa,
        assistant["assistant"]["coordinationProjectId"]
            .as_str()
            .unwrap(),
    );
    pa.daemon.options.mcp_executable = previous;
    let tools = catalog(&pa);
    for suffix in ["quota", "suggest"] {
        let name = format!("pa_{spelling}_{suffix}");
        let key = format!("{spelling}Id");
        assert!(listed(&tools, &name)["inputSchema"]["properties"][&key].is_object());
        // The synthetic PA has no quota grant. Both spellings must reach the
        // scoped provider and fail there, never at catalog or schema lookup.
        let check = |tool: &str, arg: &str| {
            let value = pa.mcp_as_agent(0, tool, json!({(arg):"fixture"})).unwrap();
            println!("Native catalog {spelling}: {tool} {arg} -> {value}");
            assert!(
                value
                    .to_string()
                    .contains(&format!("{spelling}_outside_scope")),
                "{value}"
            );
        };
        check(&format!("pa_profile_{suffix}"), "profileId");
        if !old {
            check(&name, "accountId");
            check(&name, "profileId");
        }
    }
    pa.finish(LOOSE);
}

#[test]
fn native_account_catalog_and_legacy_calls() {
    accounts(None);
}

#[test]
#[ignore = "supply an exact pinned predecessor cutex-mcp in INPUT_LEDGER_PREVIOUS_MCP"]
fn native_pinned_account_catalog_and_calls() {
    let path = PathBuf::from(std::env::var_os("INPUT_LEDGER_PREVIOUS_MCP").unwrap());
    assert!(path.is_absolute() && path.is_file());
    accounts(Some(path));
}

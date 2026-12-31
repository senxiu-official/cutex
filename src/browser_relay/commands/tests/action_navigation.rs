use super::*;
use crate::browser_relay::{agent_api, results, script};
use crate::management::v2::request_idempotency::{BeginRequest, RequestIdempotencyRepository};

fn operation(kind: &str) -> Value {
    json!({"kind":"tab.act","action":{"kind":kind,"ref":"r1"}})
}

fn dispatch(
    f: &Fixture,
    repo: &RequestIdempotencyRepository,
    scope: &str,
    id: &str,
    kind: &str,
) -> Value {
    let op = operation(kind);
    let mut admission = f.admission(id, op.clone());
    let BeginRequest::Forward(claim) = repo
        .begin_for_method("browser/write", scope, id, &op)
        .unwrap()
    else {
        panic!("action {id} did not get a fresh slot")
    };
    admission.claim = Some(claim);
    {
        // A fresh read supplies the ref for each click.
        let mut state = f.relay.state.lock().unwrap();
        let lease = state.leases.get_mut(&f.lease).unwrap();
        lease.page_generation = Some(2);
        lease.refs.insert("r1".into());
    }
    f.relay.enqueue(admission).unwrap();
    f.dispatch()
}

#[test]
fn acknowledged_navigation_releases_capacity_and_replays_without_dispatch() {
    let root = std::env::temp_dir().join(format!("action-nav-{}", uuid::Uuid::new_v4()));
    let repo = RequestIdempotencyRepository::open(&root, "fixture".into()).unwrap();
    let prefix = format!("browser:{}:", "a".repeat(64));
    let scope = format!("{prefix}session:{}:d", "b".repeat(64));
    let f = Fixture::new();
    for i in 0..18 {
        let id = format!("ack-{i}");
        let nav = ["started", "same_document", "committed"][i % 3];
        let frame = dispatch(&f, &repo, &scope, &id, "click");
        let result = json!({"kind":"tab.act","pageGeneration":2,"navigation":nav});
        let reply = f.result(&frame, "succeeded", Some(result.clone()));
        assert!(!f.relay.accept_result(&f.binding(), &id, reply).unwrap());
        let receipt = f.relay.receipt(&id).unwrap();
        assert_eq!(receipt.status, Status::Succeeded);
        let projected: Value = serde_json::from_str(
            receipt.content.as_ref().unwrap().value["content"][0]["text"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(projected, result);
        assert!(f.relay.state.lock().unwrap().leases[&f.lease]
            .refs
            .is_empty());
        agent_api::settle_receipt(&repo, &receipt).unwrap();
        let stored = repo.browser_lookup(&prefix, &id).unwrap();
        assert_eq!(stored[0].state, "completed");
        assert!(matches!(
            repo.begin(&scope, &id, &operation("click")).unwrap(),
            BeginRequest::Completed(_)
        ));
        assert_eq!(
            repo.begin(&scope, &id, &operation("hover")).unwrap(),
            BeginRequest::Conflict
        );
        f.relay.delivered(&id);
    }
    assert!(f.stream.receiver.try_recv().is_err());
    drop(repo);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn missing_or_invalid_navigation_receipts_never_authorize_reexecution() {
    let root = std::env::temp_dir().join(format!("nav-unknown-{}", uuid::Uuid::new_v4()));
    let repo = RequestIdempotencyRepository::open(&root, "fixture".into()).unwrap();
    let scope = format!("browser:{}:session:{}:d", "a".repeat(64), "b".repeat(64));
    for (id, kind, nav) in [
        ("bad", "click", Some("loaded")),
        ("mismatch", "hover", Some("started")),
        ("lost", "click", None),
    ] {
        let f = Fixture::new();
        let frame = dispatch(&f, &repo, &scope, id, kind);
        if let Some(nav) = nav {
            let reply = f.result(
                &frame,
                "succeeded",
                Some(json!({"kind":"tab.act","pageGeneration":3,"navigation":nav})),
            );
            f.relay.accept_result(&f.binding(), id, reply).unwrap();
        } else {
            f.relay.disconnect(
                "d",
                f.registration["connectionGeneration"].as_str().unwrap(),
            );
        }
        let receipt = f.relay.receipt(id).unwrap();
        assert_eq!(receipt.status, Status::OutcomeUnknown);
        agent_api::settle_receipt(&repo, &receipt).unwrap();
        assert_eq!(
            repo.begin(&scope, id, &operation(kind)).unwrap(),
            BeginRequest::OutcomeUnknown
        );
    }
    drop(repo);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn action_navigation_is_optional_and_closed() {
    let legacy = json!({"kind":"tab.act","pageGeneration":2});
    let out = results::project(legacy.clone(), "tab.act").unwrap();
    assert_eq!(out.content, results::text_result(legacy.clone()));
    let mut click = legacy.clone();
    click["navigation"] = json!("same_document");
    click["newTab"] = json!(true);
    assert_eq!(
        results::project(click.clone(), "tab.act").unwrap().content,
        results::text_result(click)
    );
    for bad in [
        Value::Null,
        json!(false),
        json!(0),
        json!("SameDocument"),
        json!("started "),
        json!(["started"]),
        json!({"started":null}),
        json!({"url":"https://invalid.example"}),
    ] {
        let mut payload = legacy.clone();
        payload["navigation"] = bad;
        assert!(results::project(payload, "tab.act").is_err());
    }
    assert!(results::project(json!({"kind":"tab.act","pageGeneration":2,"navigation":"started","scroll":{"dx":0,"dy":1,"atEdge":false}}),"tab.act").is_err());
    assert!(results::project(json!({"kind":"tab.navigate","pageGeneration":2,"url":"about:blank","navigation":"committed"}),"tab.navigate").is_err());
}

#[test]
#[ignore = "requires Node >=24.9.0, mandatory in the Linux release suite"]
fn script_click_sees_navigation_from_the_projected_action() {
    assert!(
        script::node().is_some(),
        "set CUTEX_BROWSER_SCRIPT_NODE to an absolute path to Node >=24.9.0"
    );
    // The release runner checks for surviving child processes immediately
    // after this test. Reap the kernel even if an assertion unwinds.
    struct Session(String);
    impl Drop for Session {
        fn drop(&mut self) {
            script::reset_for_test(&self.0);
        }
    }
    let session = Session(format!("cutex.nav-{}", uuid::Uuid::new_v4()));
    let mut calls = 0;
    let run = script::run(
        &session.0,
        "nav-script",
        "Click",
        r#"
        const result = await browser.tab('g').click('r1');
        return { navigation: result.navigation, pageGeneration: result.pageGeneration };
    "#,
        &mut |_, tool, args| {
            calls += 1;
            assert_eq!(tool, "browser_act");
            assert_eq!(args["action"]["kind"], "click");
            results::project(
                json!({"kind":"tab.act","pageGeneration":3,"navigation":"committed"}),
                "tab.act",
            )
            .unwrap()
            .content
        },
    )
    .unwrap();
    assert_eq!(calls, 1);
    assert!(!run.failed, "{}", run.content);
    let report: Value =
        serde_json::from_str(run.content["content"][0]["text"].as_str().unwrap()).unwrap();
    let output: Value = serde_json::from_str(report["output"].as_str().unwrap()).unwrap();
    assert_eq!(output, json!({"navigation":"committed","pageGeneration":3}));
}

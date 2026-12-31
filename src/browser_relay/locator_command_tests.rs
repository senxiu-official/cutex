#[test]
fn browser_locator_files_negotiate_each_feature_and_pin_the_resolved_document() {
    let files_only = Fixture::with_capabilities(vec![files::CAPABILITY.into()]);
    let locator_only = Fixture::with_capabilities(vec![LOCATOR_V1.into()]);
    let both = Fixture::with_capabilities(vec![LOCATOR_V1.into(), files::CAPABILITY.into()]);
    let agent = both.admission("agent", json!({})).authority.agent;
    let query = AgentCommand {
        request_id: "find".into(), tool: "browser_find".into(),
        arguments: json!({"title":"Input","guestId":"g","query":{"locator":[{"by":"css","value":"input"}],"strict":true,"state":"enabled"}}),
    };
    let set = AgentCommand {
        request_id: "files".into(), tool: files::TOOL.into(),
        arguments: json!({"title":"Select","guestId":"g","mode":"set","ref":"r1","fileRefs":["cutex:file/fixture"],"checkOnly":true}),
    };
    assert_eq!(files_only.relay.plan(&agent,&query).err().unwrap().code, "unsupported_operation");
    assert!(locator_only.relay.plan(&agent,&query).is_ok());
    assert_eq!(locator_only.relay.plan(&agent,&set).err().unwrap().code, "unsupported_operation");
    for fixture in [&files_only, &locator_only] {
        assert!(fixture.stream.receiver.try_recv().is_err());
    }

    let file_ready = || {
        let state = both.relay.state.lock().unwrap();
        crate::browser_relay::script_capabilities::supported(
            &state.devices["d"], &state.leases[&both.lease], files::CAPABILITY,
        )
    };
    assert!(!file_ready());
    let mut lookup = both.admission("find", json!({}));
    lookup.plan = both.relay.plan(&agent, &query).unwrap();
    both.relay.enqueue(lookup).unwrap();
    let frame = both.dispatch();
    assert_eq!(frame["operation"]["query"]["state"], "enabled");
    let observed = both.result(&frame, "succeeded", Some(json!({
        "kind":"tab.find","pageGeneration":5,"snapshotId":1,"url":"http://localhost/","truncated":false,
        "nodes":[{"ref":"r1","role":"button","name":"Upload"}],
        "match":{"count":1,"matched":true,"elapsedMs":1,"enabled":true,"visible":false}
    })));
    both.relay.accept_result(&both.binding(), "find", observed).unwrap();
    assert_eq!(both.relay.plan(&agent, &set).err().unwrap().code, "stale_ref");
    both.relay.delivered("find");
    assert!(file_ready());
    assert_eq!(both.relay.plan(&agent, &set).unwrap().operation["ref"], "r1");
    let mut admission = both.admission("files", json!({}));
    admission.plan = both.relay.plan(&agent, &set).unwrap();
    {
        let mut state = both.relay.state.lock().unwrap();
        let lease = state.leases.get_mut(&both.lease).unwrap();
        assert!(lease.locator_refs);
        lease.page_generation = Some(6);
    }
    // Even a ref string reused in a new document cannot take the queued selection.
    assert_eq!(both.relay.enqueue(admission).unwrap_err().code, "stale_ref");
    assert!(both.stream.receiver.try_recv().is_err());
}

#[test]
fn browser_locator_negotiation_and_lease_recheck_before_input() {
    let old = Fixture::new();
    let fresh = Fixture::with_capabilities(vec![LOCATOR_V1.into()]);
    let agent = old.admission("agent", json!({})).authority.agent;
    let mut input = AgentCommand {
        request_id: "fixture".into(),
        tool: "browser_find".into(),
        arguments: json!({"title":"Find","guestId":"g","query":{"locator":[{"by":"text","value":"A"}],"strict":true,"state":"actionable"}}),
    };
    let op = operation(&input).unwrap();
    assert!(!has_side_effects(&op));
    assert_eq!(
        old.relay.plan(&agent, &input).err().unwrap().code,
        "unsupported_operation"
    );
    assert_eq!(
        old.relay
            .enqueue(old.admission("probe", op.clone()))
            .unwrap_err()
            .code,
        "unsupported_operation"
    );
    assert!(old.stream.receiver.try_recv().is_err());
    assert_eq!(fresh.relay.plan(&agent, &input).unwrap().operation, op);
    input.arguments["query"] = json!({"text":"A"});
    for fixture in [&old, &fresh] {
        assert_eq!(
            fixture.relay.plan(&agent, &input).unwrap().operation,
            json!({"kind":"tab.find","query":{"text":"A"}})
        );
    }
    fresh
        .relay
        .enqueue(fresh.admission("query", op.clone()))
        .unwrap();
    let frame = fresh.dispatch();
    let result = fresh.result(&frame,"succeeded",Some(json!({"kind":"tab.find","pageGeneration":1,"snapshotId":1,"url":"http://localhost/","nodes":[{"ref":"r1","role":"button","name":"A"}],"truncated":false,"match":{"count":1,"matched":true,"elapsedMs":5}})));
    fresh
        .relay
        .accept_result(&fresh.binding(), "query", result)
        .unwrap();
    fresh.relay.delivered("query");
    let click = json!({"kind":"tab.act","action":{"kind":"click","ref":"r1"}});
    fresh
        .relay
        .enqueue(fresh.admission("click", click.clone()))
        .unwrap();
    let marker = fresh.stream.receiver.recv().unwrap();
    {
        let mut state = fresh.relay.state.lock().unwrap();
        let device = state.devices.get_mut("d").unwrap();
        device.tab_observations = Some((
            Instant::now(),
            [(
                fresh.lease.clone(),
                TabObservation {
                    lease_id: fresh.lease.clone(),
                    committed_url: None,
                    pending_url: None,
                    title: "A".into(),
                    page_generation: 1,
                    loading: false,
                    controller: TabController::Agent,
                    availability: TabAvailability::Paused,
                },
            )]
            .into_iter()
            .collect(),
        ));
    }
    assert!(fresh
        .relay
        .prepare_frame(&fresh.binding(), &marker)
        .unwrap()
        .is_none());
    assert_eq!(
        fresh
            .relay
            .enqueue(fresh.admission("paused", op.clone()))
            .unwrap_err()
            .code,
        "owner_paused"
    );
    assert_eq!(fresh.relay.receipt("click").unwrap().code.unwrap().code, "owner_paused");
    // A paused or unavailable tab is not a missing capability. Block before
    // the file broker or native input path, even on partial registrations.
    for (controller, availability, code) in [
        (TabController::Agent, TabAvailability::Paused, "owner_paused"),
        (TabController::Owner, TabAvailability::Background, "owner_paused"),
        (TabController::Agent, TabAvailability::Unavailable, "browser_unavailable"),
    ] {
        {
            let mut state = fresh.relay.state.lock().unwrap();
            let device = state.devices.get_mut("d").unwrap();
            let tab = device.tab_observations.as_mut().unwrap().1.get_mut(&fresh.lease).unwrap();
            tab.controller = controller;
            tab.availability = availability;
        }
        for (tool, mut arguments) in [
            ("browser_act", json!({"action":{"kind":"click","ref":"r1"}})),
            ("browser_act", json!({"action":{"kind":"dblclick","ref":"r1"}})),
            (files::TOOL, json!({"mode":"set","ref":"r1","fileRefs":["cutex:file/fixture"]})),
        ] {
            arguments["guestId"] = json!("g");
            arguments["title"] = json!("Test");
            let input = AgentCommand { request_id:"blocked".into(), tool:tool.into(), arguments };
            assert_eq!(fresh.relay.plan(&agent, &input).err().unwrap().code, code);
        }
    }
    {
        let mut state = fresh.relay.state.lock().unwrap();
        let device = state.devices.get_mut("d").unwrap();
        let tab = device
            .tab_observations
            .as_mut()
            .unwrap()
            .1
            .get_mut(&fresh.lease)
            .unwrap();
        tab.availability = TabAvailability::Background;
        tab.page_generation = 2;
    }
    assert_eq!(
        fresh
            .relay
            .enqueue(fresh.admission("redrawn", click))
            .unwrap_err()
            .code,
        "stale_ref"
    );
    {
        let mut state = fresh.relay.state.lock().unwrap();
        state.devices.get_mut("d").unwrap().registration.executor = "extension".into();
    }
    assert_eq!(
        fresh
            .relay
            .enqueue(fresh.admission("extension", op))
            .unwrap_err()
            .code,
        "unsupported_operation"
    );
    assert!(fresh.stream.receiver.try_recv().is_err());
}

#[test]
fn browser_locator_scopes_features_to_the_current_live_lease() {
    use crate::browser_relay::script_capabilities::{advertised as capabilities, supported};
    let old = Fixture::new();
    let host = json!([ACTION_EVIDENCE_V1, ERROR_DETAIL_V1, LOCATOR_V1, CLICK_DIALOG_V1,
        crate::browser_relay::content::CAPABILITY, crate::browser_relay::edit_actions::CAPABILITY, files::CAPABILITY,
        files::TRANSFER_DEADLINE]);
    assert_eq!(
        capabilities(&old.relay),
        json!({"host":host,"device":[]})
    );
    let f = Fixture::with_capabilities(vec![LOCATOR_V1.into()]);
    assert_eq!(
        capabilities(&f.relay),
        json!({"host":host,"device":[LOCATOR_V1]})
    );
    let mut state = f.relay.state.lock().unwrap();
    let active =
        |state: &State| supported(&state.devices["d"], &state.leases[&f.lease], LOCATOR_V1);
    assert!(active(&state));
    state.leases.get_mut(&f.lease).unwrap().view.state = "pending".into();
    assert!(!active(&state));
    state.leases.get_mut(&f.lease).unwrap().view.state = "active".into();
    let generation = state.leases[&f.lease].generation.clone();
    state.leases.get_mut(&f.lease).unwrap().generation = "previous".into();
    assert!(!active(&state));
    state.leases.get_mut(&f.lease).unwrap().generation = generation;
    state.devices.get_mut("d").unwrap().sender = None;
    assert!(!active(&state));
}

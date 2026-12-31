struct AssistantBusHome {
    previous: Option<std::ffi::OsString>,
    _alias: crate::test_support::PrivateMarkerAlias,
}

impl AssistantBusHome {
    fn new(fixture: &Fixture) -> Self {
        let previous = Self {
            previous: std::env::var_os("CUTEX_TEST_PRIVATE_HOME"),
            _alias: crate::test_support::PrivateMarkerAlias::suspend(),
        };
        let home = fixture._home.root();
        std::fs::write(home.join(crate::config::paths::PRIVATE_HOME_MARKER), b"assistant contact").unwrap();
        unsafe { std::env::set_var("CUTEX_TEST_PRIVATE_HOME", home) };
        previous
    }
}

impl Drop for AssistantBusHome {
    fn drop(&mut self) {
        unsafe {
            match self.previous.take() {
                Some(previous) => std::env::set_var("CUTEX_TEST_PRIVATE_HOME", previous),
                None => std::env::remove_var("CUTEX_TEST_PRIVATE_HOME"),
            }
        }
    }
}

#[test]
fn pa_member_legacy_storage_keeps_list_tell_and_alarm_wake() {
    use crate::personal_assistants::Store;
    let mut fixture = Fixture::new();
    let _home = AssistantBusHome::new(&fixture);
    let assistant = fixture.add_assistant();
    let session = assistant.session_id.as_deref().unwrap();
    member_gate(&fixture, session, false);
    let replace = |sql| {
        let conn = Store::open_default().unwrap().connection().unwrap();
        assert_eq!(conn.execute(sql, [&assistant.id]).unwrap(), 1);
    };
    replace("UPDATE pa_assistants SET body=json_remove(body,'$.parity') WHERE id=?1");
    let listed = fixture.call(session, FACADE_AGENT_NAMES, AGENT_LIST, json!({"name":"successor"}), "legacy-list");
    assert_eq!(listed["agents"][0]["name"], "successor", "{listed}");
    let sent = fixture.call(session, FACADE_AGENT_NAMES, AGENT_TELL,
        json!({"to":"successor","text":"Review","wake":true}), "legacy-tell");
    assert_eq!(sent["deliveryKind"], "wake", "{sent}");
    assert_eq!(fixture.sent.borrow().as_slice(), std::slice::from_ref(&fixture.next));
    authorize_alarm_wake(&fixture.world, session, &fixture.next, 0).unwrap();

    // A present object never inherits the omitted memberContact flag.
    replace("UPDATE pa_assistants SET body=json_set(body,'$.parity',json_object('agendaRead',json('true'))) WHERE id=?1");
    let denied = fixture.call(session, FACADE_AGENT_NAMES, AGENT_LIST, json!({"name":"successor"}), "partial-list");
    assert_eq!(denied["code"], "assistant_capability_disabled", "{denied}");
    assert!(authorize_alarm_wake(&fixture.world, session, &fixture.next, 0).is_err());
}

#[test]
fn pa_member_tell_wakes_and_reply_requires_a_delivered_message_and_current_scope() {
    use crate::agent_bus::{contact_delivery, model::AgentBusMessage};
    use crate::management::v2::agent_bus_state::{
        agent_bus_message_repository, AgentBusMessageMeta, AgentBusQueuedMessage,
    };
    use crate::personal_assistants::{Store, Update};
    let mut fixture = Fixture::new();
    let _home = AssistantBusHome::new(&fixture);
    let assistant = fixture.add_assistant();
    let session = assistant.session_id.as_deref().unwrap();
    let member = &fixture.next;
    let mut records = crate::session::store::load_cutex_session_store().unwrap();
    for id in [session, member] {
        let mut record = crate::session::model::CutexSessionRecord::new(id.to_owned(), None,
            crate::platform::host::current_host_name(), fixture._home.root().display().to_string(), None).unwrap();
        record.agent_enabled = true;
        records.sessions.insert(id.to_owned(), record);
    }
    crate::session::store::save_cutex_session_store(&records).unwrap();
    member_gate(&fixture, session, false);
    let reply = |caller, action| fixture.call(caller, FACADE_AGENT_NAMES, AGENT_TELL,
        json!({"to":session,"text":"Received"}), action);
    assert_ne!(reply(member, "before-contact")["ok"], true);
    let captured = RefCell::new(Vec::new());
    let send = |tell: &TellSend<'_>| {
        assert_eq!(tell.to, member);
        captured.borrow_mut().push((tell.wake, tell.facts.clone()));
        Ok(json!({"ok":true}))
    };
    let tell = |args, action| fixture.call_with_send(session, FACADE_AGENT_NAMES, AGENT_TELL, args, action, &send);
    let scoped = json!({"to":"successor","targetScope":{"kind":"project","projectId":fixture.project},"text":"Review"});
    let first = tell(scoped.clone(), "pa-to-member");
    assert_eq!(first["deliveryKind"], "wake", "{first}");
    assert_eq!(tell(scoped, "pa-to-member"), first);
    assert_ne!(tell(json!({"to":member,"targetScope":{"kind":"project","projectId":"elsewhere"},"text":"no"}), "wrong-scope")["ok"], true);
    let quiet = tell(json!({"to":member,"text":"Quiet","wake":false}), "pa-quiet");
    assert_eq!(quiet["deliveryKind"], "note", "{quiet}");
    let sent = captured.borrow();
    assert_eq!(sent.len(), 2);
    assert!(sent[0].0 && !sent[1].0 && sent[0].1.reply_only);
    let meta = AgentBusMessageMeta { facts: sent[1].1.clone(), ..Default::default() };
    assert_eq!(meta.facts.assistant_project.as_deref(), Some(fixture.project.as_str()));
    let envelope: AgentBusMessage = serde_json::from_value(json!({
        "id":format!("pa-message-{}", uuid::Uuid::new_v4()), "from":"rt-from","to":"rt-to","content":"Quiet",
        "fromCutexSessionId":session,"toCutexSessionId":member,"deliveryMode":"passive",
        "triggerTurn":false,"createdAtEpochSecs":1234
    })).unwrap();
    let repository = agent_bus_message_repository().unwrap();
    repository.record_queued_with_meta(AgentBusQueuedMessage {
        owner_cutex_session_id: member.clone(), message_id: envelope.id.clone(),
        from_cutex_session_id: Some(session.into()), to_cutex_session_id: member.clone(),
        from_runtime_agent_id: Some("rt-from".into()), to_runtime_agent_id: Some("rt-to".into()),
        delivery_mode: "passive".into(), content: envelope.content.clone(), queued_at: Utc::now(),
        canonical_envelope: envelope.clone(), semantic_sha256: crate::asks::sha256_hex(b"Quiet"),
    }, meta.clone()).unwrap();
    assert_ne!(reply(member, "pending")["ok"], true);
    contact_delivery::admit(&envelope, Some(&meta)).unwrap();
    let receipt = crate::app_server::commands::InterAgentContextPersistedReceipt {
        schema: None, receipt_id: "a4r_assistant".into(), thread_id: Some("thread".into()),
        message_id: Some(envelope.id.clone()), semantic_sha256: Some(crate::asks::sha256_hex(b"Quiet")),
        response_item_id: "amsg_assistant".into(), turn_id: "turn-member".into(), rollout_ordinal: 1,
    };
    assert!(repository.record_delivered(member, &envelope.id, &receipt, Utc::now()).unwrap());
    let answer = reply(member, "reply");
    assert_eq!(answer["ok"], true, "{answer}");
    assert!(answer["communicationId"].is_string(), "{answer}");
    assert_eq!(reply(member, "reply"), answer);
    assert_ne!(reply(&fixture.caller, "other-member")["ok"], true);
    assert_ne!(fixture.call(member, FACADE_AGENT_NAMES, AGENT_DELEGATE,
        json!({"target":session,"text":"no"}), "backwards")["ok"], true);
    let pa = Store::open_default().unwrap();
    let off = pa.configure("owner", &assistant.id, "turn-off-member-contact", assistant.revision,
        &Update::Parity {
            parity: crate::personal_assistants::parity::Settings {
                member_contact: false,
                ..Default::default()
            },
        }, |_| Ok(())).unwrap();
    for (tool, arguments) in [
        (AGENT_LIST, json!({"name":"successor"})),
        (AGENT_TELL, json!({"to":"successor","text":"test"})),
        (AGENT_DELEGATE, json!({"target":"successor","text":"test"})),
    ] {
        let output = fixture.call(session, FACADE_AGENT_NAMES, tool, arguments, "member-contact-off");
        assert_eq!(output["code"], "assistant_capability_disabled", "{tool}: {output}");
    }
    assert!(contact_delivery::admit(&envelope, Some(&meta)).is_err());
    assert_ne!(reply(member, "member-contact-off-reply")["ok"], true);
    let on = pa.configure("owner", &assistant.id, "turn-on-member-contact", off.revision,
        &Update::Parity { parity: Default::default() }, |_| Ok(())).unwrap();
    let listed = fixture.call(session, FACADE_AGENT_NAMES, AGENT_LIST, json!({"name":"successor"}), "member-contact-on");
    assert_eq!(listed["agents"][0]["name"], "successor", "{listed}");

    pa.configure("owner", &assistant.id, "revoke-project",
        on.revision, &Update::Settings {
            name: assistant.config.name, project_ids: Default::default(),
        }, |_| Ok(())).unwrap();
    assert!(contact_delivery::admit(&envelope, Some(&meta)).is_err());
    assert_ne!(reply(member, "after-revoke")["ok"], true);
}

#[test]
fn pa_member_inbox_can_list_but_cannot_send() {
    use crate::personal_assistants::{Grants, Store, Tier, Update};
    let mut fixture = Fixture::new();
    let assistant = fixture.add_assistant();
    let session = assistant.session_id.as_deref().unwrap();
    Store::open_default().unwrap().configure("owner", &assistant.id, "inbox-only", assistant.revision,
        &Update::Grants { grants: Grants { tier: Tier::Inbox, ..Default::default() } }, |_| Ok(())).unwrap();
    let lookup = fixture.call(session, FACADE_AGENT_NAMES, AGENT_LIST, json!({"name":"successor"}), "view");
    assert_eq!(lookup["agents"][0]["name"], "successor", "{lookup}");
    let send = fixture.call(session, FACADE_AGENT_NAMES, AGENT_TELL, json!({"to":"successor","text":"test"}), "write");
    assert_eq!(send["code"], "project_observe_only", "{send}");
    let delegate = fixture.call(session, FACADE_AGENT_NAMES, AGENT_DELEGATE,
        json!({"target":"successor","text":"test"}), "delegate");
    assert_eq!(delegate["code"], "project_observe_only", "{delegate}");
    assert!(fixture.sent.borrow().is_empty());
    assert!(fixture.store.snapshot().unwrap().asks.is_empty());
}

#[test]
fn pa_member_coordinator_respects_observe_for_one_local_project() {
    use crate::personal_assistants::{project_rules, Store, Tier};
    let mut fixture = Fixture::new();
    let _home = AssistantBusHome::new(&fixture);
    let assistant = fixture.add_assistant();
    assert_eq!(assistant.grants.tier, Tier::Coordinator);
    let session = assistant.session_id.as_deref().unwrap();
    let observed = "observed-project";
    let member = fixture.caller.clone();
    let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
    {
        let _fence = roster.lock_mutations().unwrap();
        roster.with_state(true, |mut state| {
            let project = crate::agent_management::ProjectId::new(observed).unwrap();
            let id = crate::role_revision::CutexSessionId::new(member.clone()).unwrap();
            state.project_states.insert(project.clone(), serde_json::from_value(json!({
                "project_id":observed,"lifecycle":"active","revision":1,"created_at":"2026-10-27T00:00:00Z",
                "updated_at":"2026-10-27T00:00:00Z","archived_at":null,"workspace_root":null,"last_director_epoch":null
            })).unwrap());
            state.current_project_memberships.get_mut(&id).unwrap().project_id = Some(project);
            Ok((state, (), true))
        }).unwrap();
    }
    fixture.world.directory.agents.get_mut(&member).unwrap().project = Some(observed.into());
    let store = Store::open_default().unwrap();
    store.reconcile_project_catalog(&roster.directory_snapshot_shared().unwrap()).unwrap();
    let home = &assistant.config.home_instance_id;
    let rules: Vec<project_rules::Rule> = serde_json::from_value(json!([
        {"id":"write","scope":{"kind":"project","ref":{"instanceId":home,"projectId":fixture.project}},
            "effect":"include","role":"coordinate"},
        {"id":"read","scope":{"kind":"project","ref":{"instanceId":home,"projectId":observed}},
            "effect":"include","role":"observe"}
    ])).unwrap();
    let preview = store.preview_project_rules(&assistant.id, Some(&rules)).unwrap();
    store.save_project_rules(&assistant.id, &serde_json::from_value(json!({
        "actionId":"mixed","expectedRevision":0,"expectedDirectoryRevision":preview["directoryRevision"],
        "expectedCatalogRevision":preview["catalogRevision"],"rules":rules,"migrationDigest":preview["migrationDigest"]
    })).unwrap()).unwrap();
    member_gate(&fixture, session, false);
    let call = |tool, args, action| fixture.call(session, FACADE_AGENT_NAMES, tool, args, action);
    let listed = call(AGENT_LIST, json!({"project":observed,"include_offline":true}), "read");
    assert_eq!(listed["agents"][0]["name"], "member", "{listed}");
    let refused = call(AGENT_TELL, json!({"to":member,"text":"test"}), "deny-send");
    assert_eq!(refused["code"], "project_observe_only", "{refused}");
    let refused = call(AGENT_DELEGATE, json!({"target":member,"text":"test"}), "deny-delegate");
    assert_eq!(refused["code"], "project_observe_only", "{refused}");
    assert!(fixture.sent.borrow().is_empty() && fixture.store.snapshot().unwrap().asks.is_empty());
    let sent = call(AGENT_TELL, json!({"to":fixture.next,"text":"test","wake":false}), "allow-send");
    assert_eq!(sent["ok"], true, "{sent}");
}

fn member_gate(fixture: &Fixture, session: &str, review: bool) {
    use crate::agent_management::envelope::SandboxLevel;
    use crate::asks::gate::tests::party;
    let mut inputs = fixture.world.inputs.borrow_mut();
    let level = if review { SandboxLevel::WorkspaceWrite } else { SandboxLevel::FullAccess };
    inputs.requester = Some(party(session, level, &[], "same"));
    inputs.target = party(&fixture.next, SandboxLevel::FullAccess, &[], "same");
    inputs.requester.as_mut().unwrap().caps.reach = Some(vec!["project:private-coordination".into()]);
    inputs.target.caps.reach = Some(vec![format!("project:{}", fixture.project)]);
}

#[test]
fn pa_member_preflight_pins_but_does_not_preserve_lost_membership() {
    use crate::asks::scheduler::{self, tests::FakeRuntime};
    let mut fixture = Fixture::new();
    let _home = AssistantBusHome::new(&fixture);
    let assistant = fixture.add_assistant();
    let session = assistant.session_id.as_deref().unwrap();
    member_gate(&fixture, session, false);
    let preflight = |tool, arguments| {
        let ctx = ToolContext {
            store: &fixture.store, world: &fixture.world, caller: session, now: Utc::now(),
            send: &|_| panic!("preflight sent a message"), wake_chain: &|_, _, _| None,
            clock: &Utc::now, sleep: &|| {}, wait: true, facade: FACADE_AGENT_NAMES,
        };
        crate::asks::short_ids::handle(&ctx, json!({"tool":tool,"arguments":arguments}).to_string().as_bytes())
    };
    let scope = json!({"kind":"project","projectId":fixture.project});
    let tell = preflight(AGENT_TELL, json!({"action_id":"pin-tell","targetScope":scope,"to":"successor","text":"Review"}));
    assert_eq!(tell["arguments"]["to"], fixture.next, "{tell}");
    let delegate = preflight(AGENT_DELEGATE, json!({"action_id":"pin-delegate","targetScope":scope,"target":"successor","text":"Review"}));
    assert_eq!(delegate["arguments"]["target"], fixture.next, "{delegate}");
    let created = fixture.call(session, FACADE_AGENT_NAMES, AGENT_DELEGATE,
        json!({"target":fixture.next,"targetScope":scope,"text":"Review"}), "pin-delegate");
    assert_eq!(created["ok"], true, "{created}");
    let id = fixture.ask_id("pin-delegate");
    {
        let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
        let _fence = roster.lock_mutations().unwrap();
        roster.with_state(true, |mut state| {
            let member = crate::role_revision::CutexSessionId::new(fixture.next.clone()).unwrap();
            let membership = state.current_project_memberships.get_mut(&member).unwrap();
            membership.project_id = None;
            membership.revision += 1;
            Ok((state, (), true))
        }).unwrap();
    }
    let blocked = fixture.call(session, FACADE_AGENT_NAMES, AGENT_TELL,
        json!({"to":fixture.next,"targetScope":scope,"text":"Review"}), "pin-tell");
    assert_ne!(blocked["ok"], true, "{blocked}");
    assert!(fixture.sent.borrow().is_empty());
    let runtime = FakeRuntime::idle(&[session, &fixture.next]);
    scheduler::tick(&fixture.world, &runtime, &fixture.store, Utc::now()).unwrap();
    assert_eq!(fixture.store.snapshot().unwrap().asks[&id].execution, ExecutionState::Failed);
    assert!(runtime.submitted.borrow().iter().all(|(recipient, _)| recipient != &fixture.next));
}

#[test]
fn pa_member_delegation_keeps_its_requester_and_returns_to_the_assistant() {
    use crate::asks::scheduler::{self, tests::FakeRuntime};
    let mut fixture = Fixture::new();
    let _home = AssistantBusHome::new(&fixture);
    let assistant = fixture.add_assistant();
    let session = assistant.session_id.as_deref().unwrap();
    let member = &fixture.next;
    member_gate(&fixture, session, false);
    let call = |tool, args, action| fixture.call(session, FACADE_AGENT_NAMES, tool, args, action);
    let args = json!({"target":"successor","text":"Review","targetScope":{"kind":"project","projectId":fixture.project}});
    let created = call(AGENT_DELEGATE, args.clone(), "direct");
    assert_eq!(created["ok"], true, "{created}");
    assert_eq!(call(AGENT_DELEGATE, args, "direct"), created);
    let id = fixture.ask_id("direct");
    let state = fixture.store.snapshot().unwrap();
    let ask = &state.asks[&id];
    assert!(ask.assistant_project_route);
    assert_eq!(ask.requester.session(), Some(session));
    assert_eq!(ask.controller().unwrap().as_deref(), Some(session));
    assert_eq!(ask.project_id.as_ref(), Some(&fixture.project));
    assert!(ask.routing_approval_id.is_none());
    assert_eq!(ask.execution, ExecutionState::Queued);
    assert!(!fixture.world.directory.may_interact(session, member));
    let runtime = FakeRuntime::idle(&[session, member]);
    let now = Utc::now();
    scheduler::tick(&fixture.world, &runtime, &fixture.store, now).unwrap();
    let admitted = fixture.store.snapshot().unwrap();
    assert!(admitted.leases.contains_key(member), "{:?}", admitted.asks[&id]);
    let turn = admitted.leases[member].turn_id.clone().unwrap();
    crate::asks::observe::observe(&fixture.store, member, "item/completed",
        &json!({"turnId":turn,"item":{"type":"agentMessage","text":"Review complete"}}), now).unwrap();
    crate::asks::observe::observe(&fixture.store, member, "turn/completed",
        &json!({"turn":{"id":turn,"status":"completed"}}), now).unwrap();
    scheduler::tests::finish_turn(&runtime, &fixture.store, member);
    scheduler::tick(&fixture.world, &runtime, &fixture.store, now).unwrap();
    assert!(runtime.submitted.borrow().iter().any(|(recipient, event)|
        recipient == session && event.text.contains("Review complete")));
    let read = call(DELEGATION_READ, json!({"delegation":id}), "read");
    assert!(read.to_string().contains("Review complete"), "{read}");
    let next = call(AGENT_DELEGATE, json!({"target":member,"text":"Follow up","follow_up":id,"ownershipScope":"session"}), "follow-up");
    assert_eq!(next["ok"], true, "{next}");
    let stop = call(DELEGATION_STOP, json!({"delegation":fixture.ask_id("follow-up")}), "stop");
    assert_eq!(stop["ok"], true, "{stop}");
    let reopened = call(DELEGATION_REOPEN, json!({"delegation":id,"note":"Another pass"}), "reopen");
    assert_eq!(reopened["ok"], true, "{reopened}");
}

#[test]
fn pa_member_delegation_rechecks_authority_before_lease_and_keeps_owner_review() {
    use crate::asks::scheduler::{self, tests::FakeRuntime};
    use crate::personal_assistants::{Store, Update};
    for review in [false, true] {
        let mut fixture = Fixture::new();
        let _home = AssistantBusHome::new(&fixture);
        let assistant = fixture.add_assistant();
        let session = assistant.session_id.as_deref().unwrap();
        member_gate(&fixture, session, review);
        let created = fixture.call(session, FACADE_AGENT_NAMES, AGENT_DELEGATE,
            json!({"target":fixture.next,"text":"Review"}), "pending");
        assert_eq!(created["ok"], true, "{created}");
        let id = fixture.ask_id("pending");
        let state = fixture.store.snapshot().unwrap();
        let ask = &state.asks[&id];
        assert!(ask.routing_approval_id.is_none());
        assert_eq!(ask.execution, if review { ExecutionState::PendingReview } else { ExecutionState::Queued });
        if !review {
            Store::open_default().unwrap().configure("owner", &assistant.id, "revoke", assistant.revision,
                &Update::Settings { name: assistant.config.name, project_ids: Default::default() }, |_| Ok(())).unwrap();
        }
        let runtime = FakeRuntime::idle(&[session, &fixture.next]);
        scheduler::tick(&fixture.world, &runtime, &fixture.store, Utc::now()).unwrap();
        assert!(runtime.submitted.borrow().iter().all(|(recipient, _)| recipient != &fixture.next));
        let after = fixture.store.snapshot().unwrap();
        assert!(after.asks[&id].attempts.is_empty());
        if review {
            assert_eq!(after.asks[&id].execution, ExecutionState::PendingReview);
        } else {
            assert!(!after.leases.contains_key(&fixture.next));
            assert_eq!(after.asks[&id].execution, ExecutionState::Failed);
        }
    }
}

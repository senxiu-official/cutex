//! Isolated receiver for checking the controller's actual JSON-RPC bytes.
use super::*;
use crate::app_server::client::{
    AppServerClient, AppServerClientOptions, AppServerEndpoint, AppServerEvent,
};
use crate::app_server::external_input::Envelope;
use crate::app_server::external_input::automatic_batch::{SUBMIT_METHOD, test_batch_params};
use crate::session::model::CutexSessionRuntimeBackend as Backend;
use std::net::TcpListener;

pub(crate) fn result_delivery(
    store: &Store,
    project: &str,
    agenda: &str,
    manager: &str,
    member: &str,
) {
    use crate::app_server::external_input::size::ReceiverLimit;
    use crate::asks::{
        model::*, render::ReturnItem, returns, scheduler::Submission, store::AskState,
    };
    let host = crate::platform::host::current_host_name();
    let private = "Private original member result / 成员原文";
    let ask = "delegation-private-fixture";
    let mut state = AskState::default();
    let answer = AnswerRecord {
        ask_id: ask.into(),
        answer_id: "answer-result-fixture".into(),
        attempt: 1,
        revision: 2,
        status: AnswerStatus::Completed,
        artifact_id: None,
        bytes: private.len(),
        created_at: "2026-12-01T00:00:00Z".into(),
        metadata: Default::default(),
        preview: Some(private.into()),
    };
    state
        .answers
        .insert(answer.answer_id.clone(), answer.clone());
    let mut earlier = answer.clone();
    earlier.answer_id = "answer-for-manager".into();
    state
        .answers
        .insert(earlier.answer_id.clone(), earlier.clone());
    for id in ["typical-answer", "large-answer", "notes-answer"] {
        let mut sample = answer.clone();
        sample.answer_id = id.into();
        state.answers.insert(id.into(), sample);
    }
    let item = ReturnItem::Answer {
        ask_id: ask.into(),
        title: "Private work title".into(),
        target: "Worker".into(),
        status: answer.status,
        answer_id: answer.answer_id.clone(),
        revision: answer.revision,
        inline: Some(private.into()),
        answer_bytes: private.len(),
        review: false,
        flags: Vec::new(),
        error: None,
    };
    let original:DeliveryRecord=serde_json::from_value(json!({"deliveryId":"original-occurrence","askId":ask,
        "refId":answer.answer_id,"kind":"answer","state":"claimedByWait","claimedBy":"original-wait",
        "requesterCutexSessionId":member,"createdAt":answer.created_at,"updatedAt":answer.created_at,
        "passive":true})).unwrap();
    state
        .deliveries
        .insert(original.delivery_id.clone(), original.clone());
    store
        .writer()
        .unwrap()
        .execute(
            "INSERT INTO agenda_members VALUES(?1,?2,?3,?4,?3)",
            params![project, host, ask, agenda],
        )
        .unwrap();
    let budget = ReceiverLimit::Off.budget(0);
    let items = [item];
    let clean = returns::fit_returns(&items, &budget, "test-result", 500, false);
    let fitted = |recipient: &str, d: &DeliveryRecord| {
        returns::recipient_packet(
            recipient,
            &state,
            &[d],
            &items,
            &budget,
            "test-result",
            500,
            false,
        )
    };
    let wire = |text: &str, recipient: &str| {
        let submission = Submission {
            delegation_source_v1: false,
            message_id: "test-result".into(),
            source_agent: None,
            event_type: clean.event_type,
            text: text.into(),
            asks: vec![ask.into()],
            attempt: None,
            view: None,
        };
        let binding = crate::launch::stock::ExternalInputBinding {
            version: 1,
            owner_id: recipient.into(),
            thread_id: "result-fixture-thread".into(),
            runtime_generation: 1,
            canonical_byte_limit: Default::default(),
        };
        serde_json::to_vec(&submission.envelope(&binding, false).unwrap()).unwrap()
    };
    let member_text = fitted(member, &original).text;
    assert_eq!(wire(&member_text, member), wire(&clean.text, member));
    let mut direct = original.clone();
    direct.ref_id = earlier.answer_id;
    direct.requester_cutex_session_id = manager.to_owned();
    direct.delivery_id = "manager-occurrence".into();
    let direct_text = fitted(manager, &direct).text;
    assert_eq!(direct_text, fitted(manager, &direct).text);
    let note = direct_text.strip_prefix(&clean.text).unwrap();
    assert_eq!(note.matches(context::MANAGER_UPDATE_HINT).count(), 1);
    assert!(!note.contains(private) && !note.contains("Private work title"));
    let mut duplicate = direct.clone();
    duplicate.delivery_id = "second-occurrence".into();
    assert_eq!(fitted(manager, &duplicate).text, clean.text);
    let append = || {
        for _ in 0..2 {
            result_notices::observe_member_routes(store, project, &host, ask, &state).unwrap();
        }
    };
    verify_receiving(Backend::Host, manager, true, Some(&append));
    assert!(!store
        .has_member_results(project, store.settings(project).unwrap().revision)
        .unwrap());
    assert_eq!(
        fitted(manager, &original).text,
        clean.text,
        "member-only fact was already covered"
    );
    let owner = Actor {
        id: "owner",
        authority: Authority::Owner,
    };
    let update = |action: &str, revision: i64, title: &str, status: &str, notes: &str| {
        store
            .action(
                project,
                &owner,
                action,
                &serde_json::from_value(json!({"op":"update","agendaId":agenda,
            "expectedRevision":revision,"title":title,"statusLine":status,"notes":notes}))
                .unwrap(),
            )
            .unwrap()
    };
    let typical = update(
        "typical",
        1,
        "浏览器前后台共页",
        "等遮挡复验",
        "private note",
    );
    let sample = |id: &str| {
        let mut d = direct.clone();
        d.ref_id = id.into();
        d.delivery_id = format!("occurrence-{id}");
        fitted(manager, &d).text
    };
    let typical_text = sample("typical-answer");
    assert_eq!(
        fitted(manager, &direct).text,
        direct_text,
        "replaying the original freezes the annotation"
    );
    let large = update(
        "large",
        typical["revision"].as_i64().unwrap(),
        &"<".repeat(80),
        &">".repeat(240),
        "private note",
    );
    let large_text = sample("large-answer");
    update(
        "notes-only",
        large["revision"].as_i64().unwrap(),
        &"<".repeat(80),
        &">".repeat(240),
        &"n".repeat(4000),
    );
    assert_eq!(
        sample("notes-answer"),
        large_text,
        "notes must not affect the packet"
    );
    let revision = store.settings(project).unwrap().revision;
    store
        .set_choice(project, "result-off", revision, Choice::Off)
        .unwrap();
    assert_eq!(
        wire(&fitted(manager, &direct).text, manager),
        wire(&clean.text, manager)
    );
    if let Some(directory) = crate::config::env::var_os("CUTEX_AGENDA_FIXTURE_OUTPUT") {
        std::fs::write(std::path::PathBuf::from(directory).join("result-packets.json"),serde_json::to_vec(
            &json!({"original":clean.text,"manager":direct_text,"member":member_text,"typicalManager":typical_text,"maxFieldsManager":large_text,
                "memberWireBytes":wire(&clean.text,member).len(),"offWireBytes":wire(&clean.text,manager).len()})).unwrap()).unwrap();
    }
}

pub(crate) fn rollback_delivery(project: &str, manager: &str, member: &str) {
    use crate::asks::{delivery, model::*, routing_policy::integration, store::AskStore};
    let store = Store::for_host().unwrap();
    store.set_choice(project, "enable", 0, Choice::On).unwrap();
    let agenda = tools::call(manager, json!({"op":"create","title":"Analyze results","goal":"Check return"}), "create").unwrap();
    let agenda = agenda["agendaId"].as_str().unwrap();
    let host = crate::platform::host::current_host_name();
    let asks = AskStore::open_default().unwrap();
    let roster = crate::agent_management::AgentManagementStore::open_default().unwrap().snapshot_shared().unwrap();
    let mut input = crate::asks::store::tests::new_ask("rollback", "Check results");
    input.requester = Requester::Agent { cutex_session_id: member.into(), name: None };
    input.target_cutex_session_id = manager.into();
    input.project_id = Some(project.into());
    let ask = asks.with_new_ask_state(&input, |s| {
        let (mut ask, _) = s.create_ask(input.clone(), chrono::Utc::now()).unwrap();
        integration::stamp_requester_project(&roster, &mut ask, None).unwrap();
        assert_eq!(ask.requester_project_id.as_deref(), Some(project));
        s.asks.insert(ask.ask_id.clone(), ask.clone().into());
        ask
    }).unwrap();
    let reference = AskRef {host_id: host.clone(), ask_id: ask.ask_id.clone()};
    tools::call(manager, json!({"op":"attach","agendaId":agenda,"askRef":reference,"expectedBindingRevision":0}), "attach").unwrap();
    let read = || store.detail(project, agenda, true, false).unwrap()["agenda"].clone();
    assert_eq!(read()["counts"]["byState"]["queued"], 1);
    let replay = || feed::apply_events(&store, [ask.ask_id.as_str()].into()).unwrap();
    verify_receiving(Backend::Host, manager, true, Some(&|| {
        asks.with_state(|s| {
            let mut json = serde_json::to_value(&ask).unwrap();
            assert!(json.as_object_mut().unwrap().remove("requesterProjectId").is_some());
            let mut rewritten: AskRecord = serde_json::from_value(json).unwrap();
            rewritten.execution = ExecutionState::Answered;
            rewritten.revision += 1;
            let answer = AnswerRecord {
                ask_id: ask.ask_id.clone(), answer_id: "answer-rollback".into(),
                attempt: 1, revision: 1, status: AnswerStatus::Completed, artifact_id: None,
                bytes: 4, created_at: chrono::Utc::now().to_rfc3339(), metadata: Default::default(), preview: Some("done".into()),
            };
            rewritten.answer_id = Some(answer.answer_id.clone());
            s.asks.insert(ask.ask_id.clone(), rewritten.clone().into());
            delivery::record_answer_delivery(s, &rewritten, &answer.answer_id, chrono::Utc::now()).unwrap();
            s.answers.insert(answer.answer_id.clone(), answer);
        }).unwrap();
        replay();
        replay();
        assert_eq!(read()["counts"]["byState"]["ended"], 1);
        assert_eq!(read()["latestResult"]["preview"], "done");
    }));
    let set_digest = |digest: &str| asks.with_state(|s| {
        s.asks.get_mut(&ask.ask_id).unwrap().request_sha256 = digest.to_owned();
    }).unwrap();
    set_digest("different-request");
    replay();
    assert_eq!(read()["counts"]["byState"]["unknown"], 1);
    assert_eq!(read()["counts"]["byState"]["ended"], 0);
    assert!(read()["latestResult"].is_null());
    set_digest(&ask.request_sha256);
    replay();
    assert_eq!(read()["counts"]["byState"]["ended"], 1);
}

pub(crate) fn verify(backend: Backend, session: &str, linked: bool) {
    verify_receiving(backend, session, linked, None);
}

fn verify_receiving(backend: Backend, session: &str, linked: bool, after_first: Option<&dyn Fn()>) {
    let thread = "agenda-fixture-thread";
    let mut records = crate::session::store::load_cutex_session_store().unwrap();
    let record = records.sessions.get_mut(session).unwrap();
    record.runtime_backend = backend;
    record.codex_session_id = Some(thread.into());
    record.runtime_generation = 1;
    record.memory_injection = false;
    crate::session::store::save_cutex_session_store(&records).unwrap();
    let (carrier, legacy, reports_compaction) = match backend {
        Backend::Host => ("turn/start", false, true),
        Backend::ClaudeSubscription => (SUBMIT_METHOD, false, true),
        Backend::Dsh => ("dsh/input/submit", true, false),
        Backend::Kimi => ("kimi/input/submit", true, false),
        Backend::Antigravity => ("turn/start", true, false),
        _ => unreachable!(),
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap();
    let recipient = session.to_string();
    let worker = std::thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        let mut ws = tungstenite::accept(socket).unwrap();
        let mut deliveries = Vec::new();
        let mut turns = Vec::new();
        let mut frames = Vec::new();
        while let Ok(message) = ws.read() {
            if message.is_close() {
                break;
            }
            let Ok(text) = message.into_text() else {
                continue;
            };
            let request: Value = serde_json::from_str(&text).unwrap();
            let Some(id) = request.get("id") else {
                continue;
            };
            let p = &request["params"];
            let method = request["method"].as_str().unwrap();
            if matches!(
                method,
                "thread/externalInput/submit" | "thread/inter_agent_message"
            ) {
                frames.push(p.clone());
            }
            let result = match method {
                "initialize" => json!({"userAgent":"agenda-fixture","externalInputVersion":1}),
                "test/compacted" => {
                    let item = json!({"type":"contextCompaction","id":p["itemId"]});
                    for event in [
                        json!({"method":"item/completed","params":{"threadId":thread,"turnId":p["turnId"],"item":item}}),
                        json!({"method":"thread/compacted","params":{"threadId":thread,"turnId":p["turnId"]}}),
                    ] {
                        ws.send(tungstenite::Message::text(event.to_string()))
                            .unwrap();
                    }
                    json!({})
                }
                "thread/externalInput/submit" => {
                    assert!(!legacy);
                    let env: Envelope = serde_json::from_value(p.clone()).unwrap();
                    env.validate().unwrap();
                    assert_eq!(env.owner_id, recipient);
                    assert_eq!(env.thread_id, thread);
                    assert_eq!(
                        env.message.delivery,
                        crate::app_server::external_input::Delivery::Passive
                    );
                    assert_eq!(env.message.source.id, "cutex-agendas");
                    deliveries.push((env.message.id.clone(), env.message.text));
                    json!({"version":1,"ownerId":recipient,"threadId":thread,"runtimeGeneration":1,"statuses":[{
                        "messageId":env.message.id,"semanticSha256":env.semantic_sha256,"deliveryState":"pending",
                        "receipt":null,"processing":{"state":"none","attemptId":null,"reason":null}}]})
                }
                "thread/inter_agent_message" => {
                    assert!(legacy);
                    assert_eq!(p["recipient"], recipient);
                    assert_eq!(p["threadId"], thread);
                    assert_eq!(p["author"], "cutex-agendas");
                    assert_eq!(p["deliveryMode"], "passive");
                    deliveries.push((
                        p["messageId"].as_str().unwrap().to_owned(),
                        p["content"].as_str().unwrap().to_owned(),
                    ));
                    json!({"submissionId":format!("queue-{}",deliveries.len())})
                }
                "thread/inter_agent_message/status" => {
                    let key = &p["messages"][0];
                    let sent = frames.last().unwrap();
                    assert_eq!(key["messageId"], sent["messageId"]);
                    assert_eq!(key["semanticSha256"].as_str().unwrap().len(), 64);
                    json!({"schema":"cutex/inter-agent-delivery-status/v1","threadId":thread,"statuses":[{
                        "messageId":key["messageId"],"semanticSha256":key["semanticSha256"],"state":"pending"
                    }]})
                }
                _ if method == carrier => {
                    assert_eq!(p["threadId"], thread);
                    turns.push(deliveries.len());
                    json!({"turnId":format!("t{}", turns.len())})
                }
                _ => panic!("unexpected fixture request {method}"),
            };
            ws.send(tungstenite::Message::text(
                json!({"id":id,"result":result}).to_string(),
            ))
            .unwrap();
        }
        (turns, deliveries, frames)
    });
    let client = AppServerClient::connect(AppServerClientOptions::new(
        AppServerEndpoint::LoopbackWebSocket {
            url: format!("ws://{port}/"),
            bearer_token: None,
        },
    ))
    .unwrap();
    let handle = client.handle();
    super::transport::install(&handle, session, thread, 1);
    let turn = || {
        let params = if carrier == SUBMIT_METHOD {
            test_batch_params(session, thread, 1, &uuid::Uuid::new_v4().to_string(), "delegation_result",
                crate::app_server::external_input::Delivery::AfterTurn)
        } else {
            json!({"threadId":thread})
        };
        handle.request(carrier, params).unwrap()
    };
    turn();
    if let Some(append) = after_first {
        append();
    }
    turn();
    if reports_compaction {
        for generation in 1..=2 {
            handle
                .request(
                    "test/compacted",
                    json!({"turnId":format!("t{generation}"),"itemId":format!("c{generation}")}),
                )
                .unwrap();
            loop {
                let e = client
                    .recv_event_timeout(Duration::from_secs(5))
                    .unwrap()
                    .expect("compaction event");
                handle.observe_request_hook(&e);
                if matches!(e,AppServerEvent::Notification(ref n) if n.method=="thread/compacted") {
                    break;
                }
            }
            turn();
            turn();
        }
    }
    handle.shutdown().unwrap();
    let (turns, deliveries, frames) = worker.join().unwrap();
    let mut expected = if reports_compaction {
        vec![1, 1, 2, 2, 3, 3]
    } else {
        vec![1, 1]
    };
    if after_first.is_some() {
        for count in &mut expected[1..] {
            *count += 1;
        }
        assert_eq!(
            deliveries
                .iter()
                .filter(|(_, text)| text.contains(context::MANAGER_UPDATE_HINT))
                .count(),
            1
        );
    }
    assert_eq!(
        turns,
        if linked {
            expected
        } else {
            vec![0; expected.len()]
        },
        "{backend:?}"
    );
    let mut keys = std::collections::HashSet::new();
    for (key, text) in &deliveries {
        assert!(keys.insert(key), "duplicate delivery {key}");
        assert!(
            text.contains("Analyze results") && !text.contains("sensitive note"),
            "{text}"
        );
    }
    if linked && after_first.is_none() {
        if let Some(directory) = crate::config::env::var_os("CUTEX_AGENDA_FIXTURE_OUTPUT") {
            std::fs::write(
                std::path::PathBuf::from(directory).join(format!("wire-{backend:?}.json")),
                serde_json::to_vec(&frames).unwrap(),
            )
            .unwrap();
        }
    }
}

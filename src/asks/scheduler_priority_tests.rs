    #[test]
    fn ordinary_send_passes_unstarted_delegation_but_explicit_queue_is_fifo() {
        use crate::management::v2::user_input::{OwnerStart, parse_user_input_submit_params};
        let (store, dir) = temp_store("owner-send-priority");
        let queue = store.queue_repository().unwrap();
        let ask = store.with_state(|state| state.create_ask(new_ask("ask", "work"), Utc::now()).unwrap().0.ask_id).unwrap();
        assert_eq!(queue.owner_send_start_with_reason(TARGET, None, true).unwrap().0, OwnerStart::Ready);
        assert_eq!(queue.owner_start(TARGET, None).unwrap(), OwnerStart::Blocked);
        let params = parse_user_input_submit_params(&json!({
            "clientUserMessageId":"send", "origin":{"kind":"other","clientId":"test"},
            "strategy":"auto", "input":[{"type":"text","text":"owner"}]
        })).unwrap();
        queue.enqueue(TARGET, "thread", "send", &params).unwrap();
        let admission = queue.admission(TARGET).unwrap();
        assert_eq!(admission.items[0].kind, "owner");
        assert_eq!(admission.items[1].id, ask);
        let explicit = queued_owner(&store, "explicit");
        let admission = queue.admission(TARGET).unwrap();
        assert_eq!(admission.items[2].id, explicit.queue_id);
        // Retry/reopen preserves order; fresh sends do not pass earlier owners.
        queue.enqueue(TARGET, "thread", "send", &params).unwrap();
        assert_eq!(queue.admission(TARGET).unwrap().items, admission.items);
        assert_eq!(queue.owner_send_start_with_reason(TARGET, None, true).unwrap().0, OwnerStart::Blocked);
        let _ = std::fs::remove_dir_all(dir);
    }


    /// 12-28 Griffin stall: the delegation the idle head refused once (nothing
    /// ran) must not hold an ordinary owner send behind it; a queued flush
    /// keeps the recorded order.
    #[test]
    fn ordinary_send_passes_a_delegation_whose_only_attempt_was_refused() {
        use crate::management::v2::user_input::OwnerStart;
        let (world, world_dir) = world("owner-send-refused");
        let (store, dir) = temp_store("owner-send-refused");
        let _instance = crate::asks::store::tests::private_authority(&dir);
        let runtime = FakeRuntime::idle(&[TARGET]);
        let now = Utc::now();
        let ask = store.with_state(|state| state.create_ask(new_ask("ask", "work"), now).unwrap().0.ask_id).unwrap();
        runtime.outcomes.borrow_mut().push(SubmitOutcome::Busy { reason: "active_turn".into() });
        assert_eq!(tick(&world, &runtime, &store, now).unwrap().requeued, vec![ask.clone()]);
        store.with_state(|state| state.update_ask(&ask, now, |ask| ask.hold = None)).unwrap();
        let state = store.snapshot().unwrap();
        assert_eq!(state.asks[&ask].execution, ExecutionState::Queued);
        assert_eq!(state.asks[&ask].attempts[0].state, AttemptState::Refused);
        let queue = store.queue_repository().unwrap();
        assert_eq!(queue.owner_start(TARGET, None).unwrap(), OwnerStart::Blocked, "a queued flush keeps the order");
        assert_eq!(queue.owner_send_start_with_reason(TARGET, None, true).unwrap().0, OwnerStart::Ready);
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(world_dir);
    }

    /// The idle queue without progress (12-28): a ride-along whose idle
    /// delivery stall was bypassed no longer defers the selected delegation.
    #[test]
    fn bypassed_idle_delivery_stall_no_longer_defers_the_delegation() {
        use crate::management::v2::delivery_stall;
        let (store, dir) = temp_store("idle-stall-bypass");
        let runtime = FakeRuntime::idle(&[TARGET]);
        let now = Utc::now();
        let mut request = new_ask("stalled-head", "ask");
        request.options.if_busy = IfBusy::Fail;
        let ask = store.with_state(|state| state.create_ask(request, now).unwrap().0.ask_id).unwrap();
        let mut status = runtime.target_status(TARGET);
        let mut admission = store.queue_repository().unwrap().admission(TARGET).unwrap();
        let input = format!("ctask-{}", uuid::Uuid::new_v4().simple());
        admission.next_step.push(crate::management::v2::admission::tests_support::next_step(&input));
        status.admission = Some(admission);
        let state = store.snapshot().unwrap();
        let (_, selected) = target_plan(&state, TARGET, &status, now).unwrap();
        assert_eq!(target_wait_reason(&state, TARGET, &status, &state.asks[&ask], selected.as_deref(), now).as_deref(), Some("resultPriority"));
        assert_eq!(store.with_state(|state| plan_target(state, TARGET, &status, now)).unwrap(), None);
        assert_eq!(priority_input(TARGET, status.admission.as_ref().unwrap()).map(|row| row.id.as_str()), Some(input.as_str()));
        // Only reported: still first.
        delivery_stall::note_skip(TARGET, &input, status.runtime_generation, "admissionStale");
        delivery_stall::report(TARGET, &input);
        assert_eq!(target_wait_reason(&state, TARGET, &status, &state.asks[&ask], selected.as_deref(), now).as_deref(), Some("resultPriority"));
        // Bypassed: it stays pending and the delegation starts.
        assert!(delivery_stall::bypass(TARGET, &input, status.runtime_generation));
        assert_eq!(priority_input(TARGET, status.admission.as_ref().unwrap()), None);
        assert_eq!(target_wait_reason(&state, TARGET, &status, &state.asks[&ask], selected.as_deref(), now), None);
        assert_eq!(store.with_state(|state| plan_target(state, TARGET, &status, now)).unwrap(), Some(ask));
        delivery_stall::clear(TARGET, &input);
        let _ = std::fs::remove_dir_all(dir);
    }


    /// The tick -> admit commit with a real host queue (probe-opus-max review
    /// of 1e44cde7d): once the idle watch bypasses the eligible Bus
    /// ride-along, the delegation behind it must take the lease. The commit
    /// check uses the same predicate as the plan (`priority_input`), so a
    /// bypassed ride-along cannot turn into a silent 409 every tick.
    #[test]
    fn bypassed_ridealong_reaches_the_admit_commit() {
        const NAME: &str = "asks::scheduler::tests::bypassed_ridealong_reaches_the_admit_commit";
        if crate::test_support::test_runs_in_private_home(NAME) { return; }
        use crate::agent_bus::{delivery::AgentDeliveryMode, model::{AgentBusEnvelopeKind, AgentBusMessage, AgentMessageKind}};
        use crate::management::v2::agent_bus_state::{agent_bus_message_repository, AgentBusQueuedMessage};
        use crate::management::v2::{delivery_stall, user_input::user_input_repository};
        let repository = user_input_repository().unwrap();
        let store = repository.ask_store();
        let record = crate::session::model::CutexSessionRecord::new(
            TARGET.into(), None, crate::platform::host::current_host_name(), std::env::temp_dir().display().to_string(), None,
        ).unwrap();
        crate::session::store::with_locked_session_rows(&crate::session::store::cutex_sessions_path().unwrap(), |rows| {
            rows.insert_session(TARGET, record);
            rows.commit()?;
            Ok(())
        }).unwrap();
        let now = Utc::now();
        let bus_id = "bypass-ridealong";
        let content = "stopped background task notice";
        agent_bus_message_repository().unwrap().record_queued(AgentBusQueuedMessage {
            owner_cutex_session_id: TARGET.into(),
            message_id: bus_id.into(),
            from_cutex_session_id: Some("cutex.sender".into()),
            to_cutex_session_id: TARGET.into(),
            from_runtime_agent_id: Some("sender".into()),
            to_runtime_agent_id: Some("recipient".into()),
            delivery_mode: "after_turn".into(),
            content: content.into(),
            queued_at: now,
            canonical_envelope: AgentBusMessage {
                id: bus_id.into(),
                kind: AgentBusEnvelopeKind::Message,
                from: "sender".into(),
                to: "recipient".into(),
                from_cutex_session_id: Some("cutex.sender".into()),
                to_cutex_session_id: Some(TARGET.into()),
                content: content.into(),
                delivery_mode: AgentDeliveryMode::AfterTurn,
                trigger_turn: true,
                created_at_epoch_secs: now.timestamp() as u64,
                sender_kind: AgentMessageKind::Agent,
                display_source: None,
                submit_mode: None,
                control_type: None,
                control_payload: None,
                external_action_id: None,
                external_message_id: None,
            },
            semantic_sha256: crate::role_revision::sha256_bytes(content.as_bytes()).as_str().into(),
        }).unwrap();
        let (world, world_dir) = world("bypass-admit");
        let runtime = FakeRuntime::idle(&[TARGET]);
        let ask = store.with_state(|state| state.create_ask(new_ask("bypass-ask", "work"), now).unwrap().0.ask_id).unwrap();
        let first = tick(&world, &runtime, &store, now).unwrap();
        assert!(first.admitted.is_empty(), "control: the eligible ride-along goes first");
        assert_eq!(first.waits.get(TARGET).map(String::as_str), Some("resultPriority"));
        assert!(delivery_stall::bypass(TARGET, bus_id, 1));
        let admission = repository.admission(TARGET).unwrap();
        let row = admission.next_step.iter().find(|row| row.id == bus_id).expect("still pending");
        assert!(row.eligible && row.delivery_stall.as_ref().is_some_and(|view| view.bypassed));
        let report = tick(&world, &runtime, &store, now + chrono::Duration::seconds(1)).unwrap();
        assert_eq!(report.admitted, vec![ask.clone()], "the delegation starts behind the bypassed ride-along");
        assert_eq!(report.waits.get(TARGET), None);
        let state = store.snapshot().unwrap();
        assert!(state.leases.contains_key(TARGET));
        assert_eq!(state.asks[&ask].attempts.len(), 1);
        // The bypassed ride-along is not dropped.
        let admission = repository.admission(TARGET).unwrap();
        assert!(admission.next_step.iter().any(|row| row.id == bus_id));
        delivery_stall::clear_session(TARGET);
        let _ = std::fs::remove_dir_all(world_dir);
    }


    /// One eligible Bus ride-along for TARGET in the real host queue
    /// (private home), as an idle agent's stopped background task notice.
    fn seed_ridealong(bus_id: &str) {
        use crate::agent_bus::{delivery::AgentDeliveryMode, model::{AgentBusEnvelopeKind, AgentBusMessage, AgentMessageKind}};
        use crate::management::v2::agent_bus_state::{agent_bus_message_repository, AgentBusQueuedMessage};
        let record = crate::session::model::CutexSessionRecord::new(
            TARGET.into(), None, crate::platform::host::current_host_name(), std::env::temp_dir().display().to_string(), None,
        ).unwrap();
        crate::session::store::with_locked_session_rows(&crate::session::store::cutex_sessions_path().unwrap(), |rows| {
            rows.insert_session(TARGET, record);
            rows.commit()?;
            Ok(())
        }).unwrap();
        let now = Utc::now();
        let content = "stopped background task notice";
        agent_bus_message_repository().unwrap().record_queued(AgentBusQueuedMessage {
            owner_cutex_session_id: TARGET.into(),
            message_id: bus_id.into(),
            from_cutex_session_id: Some("cutex.sender".into()),
            to_cutex_session_id: TARGET.into(),
            from_runtime_agent_id: Some("sender".into()),
            to_runtime_agent_id: Some("recipient".into()),
            delivery_mode: "after_turn".into(),
            content: content.into(),
            queued_at: now,
            canonical_envelope: AgentBusMessage {
                id: bus_id.into(),
                kind: AgentBusEnvelopeKind::Message,
                from: "sender".into(),
                to: "recipient".into(),
                from_cutex_session_id: Some("cutex.sender".into()),
                to_cutex_session_id: Some(TARGET.into()),
                content: content.into(),
                delivery_mode: AgentDeliveryMode::AfterTurn,
                trigger_turn: true,
                created_at_epoch_secs: now.timestamp() as u64,
                sender_kind: AgentMessageKind::Agent,
                display_source: None,
                submit_mode: None,
                control_type: None,
                control_payload: None,
                external_action_id: None,
                external_message_id: None,
            },
            semantic_sha256: crate::role_revision::sha256_bytes(content.as_bytes()).as_str().into(),
        }).unwrap();
    }

    /// Review 2 (probe-opus-max, P2-1): a stall view change moves the stamp,
    /// not the revision. The fresh queue/list shows it, and so must the
    /// committed fallback a busy host returns (`admissionFresh: false`):
    /// no further event would bring the view back.
    #[test]
    fn committed_queue_list_keeps_the_stall_view() {
        const NAME: &str = "asks::scheduler::tests::committed_queue_list_keeps_the_stall_view";
        if crate::test_support::test_runs_in_private_home(NAME) { return; }
        use crate::management::v2::{delivery_stall, user_input::user_input_repository};
        let repository = user_input_repository().unwrap();
        let bus_id = "stall-view";
        seed_ridealong(bus_id);
        let view = |snapshot: &crate::management::v2::admission::AdmissionSnapshot| snapshot.next_step.iter()
            .find(|row| row.id == bus_id).map(|row| row.delivery_stall.clone());
        let (_, _, _, before, fresh_before) = repository.list_admission_or_committed(TARGET).unwrap();
        assert!(fresh_before);
        assert_eq!(view(&before), Some(None), "control: pending row, no stall yet");
        let stamp0 = delivery_stall::stamp(TARGET);
        delivery_stall::note_skip(TARGET, bus_id, 1, "taskCapture");
        assert_eq!(delivery_stall::stamp(TARGET), stamp0, "an unreported skip is not visible");
        delivery_stall::report(TARGET, bus_id);
        let stamp1 = delivery_stall::stamp(TARGET);
        let (_, _, _, fresh, is_fresh) = repository.list_admission_or_committed(TARGET).unwrap();
        let committed = repository.list_admission_committed(TARGET).unwrap().3;
        delivery_stall::clear_session(TARGET);
        assert!(is_fresh);
        assert_ne!(stamp1, stamp0, "the report moves the stamp");
        assert_eq!(fresh.revision, before.revision, "the stall view does not move the admission revision");
        assert!(view(&fresh).flatten().is_some_and(|stall| stall.stage == "taskCapture" && !stall.bypassed));
        assert!(view(&committed).expect("committed row").is_some(), "the non-fresh queue/list fallback keeps the stall view");
    }

    /// Review 2: what `bypass_stalled` takes along with the head.
    #[test]
    fn co_bypass_scope() {
        use crate::management::v2::delivery_stall::{bypass_stalled_at, bypassed, get, note_skip_at, retain_pending};
        let s = format!("co-bypass-{}", uuid::Uuid::new_v4().simple());
        let other = format!("co-bypass-other-{}", uuid::Uuid::new_v4().simple());
        let regen = format!("co-bypass-gen-{}", uuid::Uuid::new_v4().simple());
        let now = Utc::now();
        let ago = |secs: i64| now - chrono::Duration::seconds(secs);
        note_skip_at(&s, "head", 5, "taskCapture", ago(130));
        // First skipped 30 min ago at a busy hold; then (agent busy, no idle
        // skips) skipped again only 5 s ago, at an owner-first hold.
        note_skip_at(&s, "held-earlier", 5, "busyHold", ago(1800));
        note_skip_at(&s, "held-earlier", 5, "ownerFirst", ago(5));
        // Skipped only within the last two minutes.
        note_skip_at(&s, "fresh", 5, "notEligible", ago(30));
        // Another session's old entry.
        note_skip_at(&other, "elsewhere", 5, "taskCapture", ago(600));
        let others = bypass_stalled_at(&s, "head", 5, std::time::Duration::from_secs(120), now);
        assert!(bypassed(&s, "head"));
        assert!(!bypassed(&s, "fresh"), "inputs skipped for less than two minutes stay first");
        assert!(!bypassed(&other, "elsewhere"), "other sessions are untouched");
        // An older generation's entries are dropped, not bypassed.
        note_skip_at(&regen, "old-generation", 4, "taskCapture", ago(900));
        let regen_others = bypass_stalled_at(&regen, "head", 5, std::time::Duration::from_secs(120), now);
        assert!(regen_others.is_empty() && get(&regen, "old-generation").is_none());
        // A still-pending bypassed input survives the next poll; a settled one goes.
        retain_pending(&s, 5, ["head", "fresh"]);
        assert!(bypassed(&s, "head"));
        assert!(get(&s, "held-earlier").is_none());
        for session in [&s, &other, &regen] { crate::management::v2::delivery_stall::clear_session(session); }
        // Documents the current rule: the first skip time counts, not
        // continuous skipping, and the stage is not consulted.
        assert_eq!(others, vec!["held-earlier".to_string()]);
    }

// Exercise the real provider, SQLite roster, and Native-to-Bus commit with
// a simulated lifecycle and typed Native receipt. No live runtime is involved.
#[test]
fn create_and_replace_commit_each_start_once_after_native_receipt() {
    use crate::app_server::bus_bridge::{checked_delivery_roster, test_external_envelope};
    use crate::app_server::external_input::{DeliveryState, ProcessingState, ProcessingStatus, Receipt, Status};
    use crate::management::v2::agent_bus_state::{AgentBusMessageRepository, AgentBusQueuedMessage};

    let root = root("start-cas");
    let _instance = select_fixture_instance(&root);
    let provider = AgentManagementProvider::open(&root).unwrap();
    bind(&provider, "bind", "cutex.director", None);
    let lifecycle = FakeLifecycle::default();
    let bus = AgentBusMessageRepository::open(root.join("bus")).unwrap();
    let run = |request: AgentManagementRequest, count| {
        let invoke = || provider.execute(&invocation("cutex.director"), &request, &lifecycle);
        let result = invoke();
        assert_eq!(result, invoke());
        completed(result);
        assert_eq!(lifecycle.message_count(), count);
        let message = lifecycle.state.lock().unwrap().starts.last().unwrap().clone();
        let owner = message.to_cutex_session_id.as_deref().unwrap();
        let store = provider.store();
        checked_delivery_roster(store, &message, owner).unwrap();
        let binding = crate::launch::stock::ExternalInputBinding {
            version: 1, owner_id: owner.into(), thread_id: "native-worker".into(),
            runtime_generation: 7, canonical_byte_limit: Default::default(),
        };
        let native = test_external_envelope(&message, &binding).unwrap();
        assert!(bus.record_queued_isolated(AgentBusQueuedMessage {
            owner_cutex_session_id: owner.into(), message_id: message.id.clone(),
            from_cutex_session_id: message.from_cutex_session_id.clone(),
            to_cutex_session_id: owner.into(), from_runtime_agent_id: None,
            to_runtime_agent_id: Some(message.to.clone()), delivery_mode: "after_turn".into(),
            content: message.content.clone(), queued_at: chrono::Utc::now(),
            canonical_envelope: message.clone(), semantic_sha256: native.semantic_sha256.clone(),
        }).unwrap());
        let frozen = bus.freeze_external_input(owner, &message.id, |_| Ok(native)).unwrap();
        let mut receipt = Receipt {
            schema: "codex.external-input-receipt.v1".into(), receipt_id: String::new(),
            owner_id: owner.into(), thread_id: binding.thread_id, message_id: message.id.clone(),
            semantic_sha256: frozen.semantic_sha256.clone(), response_item_id: message.id.clone(),
            turn_id: "first-turn".into(), ordinal: 1,
        };
        receipt.receipt_id = receipt.digest_id();
        bus.observe_external_input(&message.id, &frozen, &Status {
            message_id: message.id.clone(), semantic_sha256: frozen.semantic_sha256.clone(),
            delivery_state: DeliveryState::ContextPersisted, receipt: Some(receipt.clone()),
            processing: ProcessingStatus { state: ProcessingState::Claimed, attempt_id: Some("first".into()), reason: None },
        }).unwrap();
        store.prepare_authority_directory().unwrap();
        let mut absent = message.clone();
        absent.external_message_id = Some("not-a-start".into());
        assert!(checked_delivery_roster(store, &absent, owner).is_err());
        assert!(checked_delivery_roster(store, &message, "cutex.other").is_err());
        for first in [true, false] {
            let current = store.presence_directory_probe().unwrap();
            let roster = checked_delivery_roster(store, &message, owner).unwrap();
            assert_eq!(roster.actions.len(), 1);
            let session_file = crate::session::store::cleanup_lock_file(&root.join("sessions.json")).unwrap();
            let (event, _) = crate::management::v2::agent_bus_state::input_ledger_deferred(||
                bus.commit_external_input_delivered(owner, &message.id, &frozen, &receipt, 7, ||
                    crate::app_server::bus_bridge::external_receipt_guard(store, session_file, || {
                        anyhow::ensure!(current()?, "delivery authority changed");
                        Ok(())
                    }, || Ok(()))
                ));
            assert_eq!(event.unwrap().is_some(), first);
        }
        assert_eq!(bus.message_state(&message.id).unwrap().unwrap().0, "delivered");
        session(owner)
    };
    let predecessor = run(create_request("first", "worker", AgentStartMode::CustomMessage), 1);
    run(AgentManagementRequest {
        schema: AgentManagementSchema::V1, action_id: action("second"), project_id: Some(project()),
        operation: AgentOperation::Replace {
            bootstrap_intent: None, predecessor_cutex_session_id: predecessor.clone(),
            policy: AgentReplacePolicy::CloseBeforeCreate, successor: spec("successor"),
            start_mode: AgentStartMode::CustomMessage, frozen_message: Some("New assignment.".into()),
        },
    }, 2);
    // CloseBeforeCreate archives reversibly. Seed permanent retirement
    // separately and make the replacement action ambiguous for the next read.
    let starts = lifecycle.state.lock().unwrap().starts.clone();
    provider.store().with_state(true, |mut state| {
        state.agents.get_mut(&predecessor).unwrap().retired_at = Some(crate::agent_management::store::now());
        Ok((state, (), true))
    }).unwrap();
    let retired = checked_delivery_roster(provider.store(), &starts[0], predecessor.as_str()).err().unwrap();
    assert!(retired.to_string().contains("recipient permanently retired"));
    provider.store().with_state(true, |mut state| {
        state.actions.get_mut(&action("first")).unwrap().external_message_id = starts[1].external_message_id.clone();
        Ok((state, (), true))
    }).unwrap();
    let owner = starts[1].to_cutex_session_id.as_deref().unwrap();
    let duplicate = checked_delivery_roster(provider.store(), &starts[1], owner).err().unwrap();
    assert!(duplicate.to_string().contains("ambiguous Management start action"));
    drop(bus);
    std::fs::remove_dir_all(root).unwrap();
}

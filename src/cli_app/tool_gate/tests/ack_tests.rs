use super::*;

#[test]
fn local_ack_rechecks_the_original_pause_after_releasing_the_flight() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::ack_tests::local_ack_rechecks_the_original_pause_after_releasing_the_flight",
    ) {
        return;
    }
    let _serial = serial();
    for change in [
        "generation",
        "intent",
        "stamp",
        "revision",
        "observed",
        "flight",
    ] {
        reset();
        let store = store("gate-local-conflict");
        online(&store, 7, false);
        pause(&store);
        store
            .with_state(|s| {
                let next = s.presence.entry("cutex.next".into()).or_default();
                next.online = true;
                next.runtime_generation = Some(7);
            })
            .unwrap();
        let mut writer = None;
        let mut flight = None;
        let mut calls = Vec::new();
        reconcile_with(
            &store,
            &mut |id, _| {
                calls.push(id.to_owned());
                if id == S {
                    let f = std::fs::File::open(store.dir().join("asks-v1.lock"))?;
                    fs2::FileExt::lock_shared(&f)?;
                    writer = Some(f);
                } else {
                    assert_eq!(pushed().lock().unwrap().schedule.reply(S), Some(Push::Set));
                    drop(writer.take().unwrap());
                    let reservation =
                        resume::Flight::claim(S).expect("first push released its flight");
                    match change {
                        "generation" => online(&store, 8, false),
                        "intent" => {
                            store.with_state(|s| cutex::asks::agent_pause::resume(s, S))?;
                            pause(&store);
                        }
                        "stamp" => {
                            let intent = automatic_gate::try_inspect(&store, |state, roster| {
                                automatic_gate::pending(state, S, roster)
                            })?
                            .flatten()
                            .unwrap();
                            let mut receipt = json!(intent);
                            receipt["stamp"] = json!(uuid::Uuid::new_v4());
                            receipt["status"] = json!(Status::Pending);
                            let replacement = serde_json::from_value(receipt)?;
                            store.with_state(|s| {
                                s.presence.get_mut(S).unwrap().automatic_gate = Some(replacement);
                            })?;
                        }
                        "revision" => prepare_before_publish_with("cutex.other", true, || Ok(()))?,
                        "observed" => observe_gate(S, false),
                        "flight" => flight = Some(reservation),
                        _ => unreachable!(),
                    }
                }
                Ok(Push::Set)
            },
            Instant::now(),
        )
        .unwrap();
        assert_eq!(calls, [S, "cutex.next"]);
        assert_eq!(
            agent_pause(&store).unwrap().automatic_turn_gate,
            Some(Status::Pending),
            "{change}"
        );
        let state = pushed().lock().unwrap();
        assert!(!state.confirmed.contains_key(S), "{change}");
        if matches!(change, "generation" | "stamp" | "intent") {
            assert_eq!(state.schedule.reply(S), None, "{change}");
        } else {
            assert_eq!(state.schedule.reply(S), Some(Push::Set), "{change}");
        }
    }
    reset();
}

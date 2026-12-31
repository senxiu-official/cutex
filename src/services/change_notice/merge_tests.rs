use super::*;

#[test]
fn unregister_does_not_delay_or_absorb_another_service() {
    let (_home, store) = fixture();
    register_api(&store);
    let first = Utc::now();
    let web = store.get("notice-web").unwrap();
    let api = store.get("notice-api").unwrap();
    let mut after = web.clone();
    after.port = 18177;
    let now = first + TimeDelta::seconds(10);
    store
        .mutate(|r| {
            r.pending_service_notices.clear();
            record(
                r,
                &web,
                Some(&after),
                &owner(),
                Action::Update,
                None,
                first,
                None,
            );
            record(r, &api, None, &owner(), Action::Unregister, None, now, None);
            Ok(())
        })
        .unwrap();
    let pending = store.load().unwrap().pending_service_notices;
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0].ready_at, first + WINDOW);
    assert_eq!(pending[1].ready_at, now);
    let repo = AgentBusMessageRepository::open(&store.dir().join("fixture-bus")).unwrap();
    assert_eq!(drain_with(&store, &repo, now, true).unwrap(), 1);
    assert!(repo
        .snapshot_by_message_id(&pending[0].id)
        .unwrap()
        .is_none());
    assert_eq!(drain_with(&store, &repo, first + WINDOW, true).unwrap(), 1);
    for n in pending {
        let payload = repo
            .canonical_message(&n.id)
            .unwrap()
            .control_payload
            .unwrap();
        assert_eq!(payload["schemaVersion"], 1);
        assert_eq!(payload["service"]["slug"], n.service.slug);
    }
}

#[test]
fn split_groups_keep_exact_ids_and_replay_without_duplicates() {
    let (_home, store) = fixture();
    register_api(&store);
    let first = Utc::now();
    two_service_edits(&store, first);
    let seed = store
        .load()
        .unwrap()
        .pending_service_notices
        .into_iter()
        .find(|n| n.service.slug == "notice-api")
        .unwrap();
    let repo = AgentBusMessageRepository::open(&store.dir().join("fixture-bus")).unwrap();
    for (count, width, large) in [(MERGE_MAX + 2, MERGE_MAX, false), (4, 2, true)] {
        let pending: Vec<_> = (0..count)
            .map(|i| {
                let mut n = seed.clone();
                n.id = format!("service-change-{}", uuid::Uuid::new_v4());
                n.service.slug = format!("split-{i}");
                if large {
                    n.changes[0].reason = Some("文".repeat(500));
                    n.changes = vec![n.changes[0].clone(); 8];
                    let size = serde_json::to_vec(&n.changes).unwrap().len();
                    assert!(size * 2 <= MERGE_BYTES && size * 3 > MERGE_BYTES);
                }
                n
            })
            .collect();
        for _ in 0..2 {
            store
                .mutate(|r| {
                    r.pending_service_notices = pending.clone();
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                drain_with(&store, &repo, first + MAX_HOLD, true).unwrap(),
                count
            );
            assert!(store.load().unwrap().pending_service_notices.is_empty());
            for chunk in pending.chunks(width) {
                let message = repo.canonical_message(&chunk[0].id).unwrap();
                assert_eq!(
                    message.control_payload.unwrap()["noticeIds"],
                    json!(chunk.iter().map(|n| &n.id).collect::<Vec<_>>())
                );
                for n in &chunk[1..] {
                    assert!(repo.snapshot_by_message_id(&n.id).unwrap().is_none());
                }
            }
        }
    }
}

#[test]
fn owner_entry_points_other_actors_and_director_copies_stay_separate() {
    let (_home, store) = fixture();
    let first = Utc::now();
    let web = store.get("notice-web").unwrap();
    let mut after = web.clone();
    after.port = 18177;
    let cli = Actor {
        name: "Owner (CLI)".into(),
        ..owner()
    };
    let agent = Actor {
        kind: ActorKind::Agent,
        id: Some(OTHER.into()),
        name: "Other".into(),
    };
    store
        .mutate(|r| {
            r.pending_service_notices.clear();
            record(
                r,
                &web,
                Some(&after),
                &owner(),
                Action::Update,
                None,
                first,
                Some(OTHER),
            );
            record(
                r,
                &web,
                Some(&after),
                &cli,
                Action::Update,
                None,
                first,
                None,
            );
            record(
                r,
                &web,
                Some(&after),
                &agent,
                Action::Update,
                None,
                first,
                None,
            );
            Ok(())
        })
        .unwrap();
    let pending = store.load().unwrap().pending_service_notices;
    assert_eq!(pending.len(), 4);
    assert_eq!(pending[0].recipient, REGISTRANT);
    assert_eq!(pending[1].recipient, OTHER);
    let repo = AgentBusMessageRepository::open(&store.dir().join("fixture-bus")).unwrap();
    assert_eq!(drain_with(&store, &repo, first + WINDOW, true).unwrap(), 4);
    for n in pending {
        let message = repo.canonical_message(&n.id).unwrap();
        assert_eq!(message.to, n.recipient);
        let payload = message.control_payload.unwrap();
        assert_eq!(payload["actor"], json!(n.actor));
        assert_eq!(payload["schemaVersion"], 1);
    }
}

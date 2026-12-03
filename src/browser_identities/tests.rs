use super::model::{
    Color, Cursor, Entry, Look, Mutation, OwnerProof, SyncReply, SyncRequest, WireEntry,
    MAX_COUNTER, MAX_ENTRIES, PAGE_SIZE,
};
use super::Store;
use serde_json::{json, Value};
use std::path::PathBuf;

fn proof() -> OwnerProof {
    OwnerProof {
        public_key: "fixture".into(),
        signature: "fixture".into(),
    }
}

fn owner_keys() -> Vec<String> {
    vec![proof().public_key]
}

const ID: &str = "1a2b3c4d";
const A: &str = "ci-11111111111111111111111111111111";
const B: &str = "ci-22222222222222222222222222222222";

struct Home(PathBuf);
impl Home {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "browser-directory-{}",
            uuid::Uuid::new_v4().simple()
        )))
    }
    fn store(&self) -> Store {
        Store::open(&self.0).unwrap()
    }
}
impl Drop for Home {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn peer(id: &str) -> crate::peers::store::Peer {
    let mut peer = crate::peers::tests::peer();
    peer.peer_id = id.into();
    peer.status = "online".into();
    peer.negotiated_features.push(super::PEER_FEATURE.into());
    peer
}

fn create(id: &str, nonce: u32) -> Mutation {
    Mutation::Create {
        mutation_id: format!("{nonce:032x}"),
        id: id.into(),
        name: "Work".into(),
        color: Color::try_from("teal".to_owned()).unwrap(),
        look: None,
    }
}

fn view(store: &Store) -> Value {
    serde_json::to_value(store.view(&[]).unwrap()).unwrap()
}

fn edit(id: &str, nonce: u32, revision: i64, name: Option<&str>, color: Option<Color>) -> Mutation {
    Mutation::Update {
        mutation_id: format!("{nonce:032x}"),
        id: id.into(),
        expected_revision: revision,
        name: name.map(str::to_string),
        color,
        look: None,
    }
}

fn pull(
    source: &Store,
    dest: &Store,
    sender: &crate::peers::store::Peer,
    receiver: &crate::peers::store::Peer,
) -> bool {
    let check = dest.poll_request(sender).unwrap().unwrap();
    let reply = source.serve(receiver, check, &owner_keys()).unwrap();
    dest.accept(sender, &proof(), reply).unwrap()
}

#[test]
fn enabling_requires_registration_and_registration_preserves_opt_out() {
    let home = Home::new();
    assert!(Store::existing(&home.0).unwrap().is_none());
    assert!(!home.0.exists());
    let store = home.store();
    let target = peer(B);
    assert!(matches!(
        store
            .serve(
                &target,
                SyncRequest {
                    owner: proof(),
                    known: None,
                    page: None,
                },
                &owner_keys()
            )
            .unwrap(),
        SyncReply::NeedsDesktop
    ));
    assert!(store.mutate(A, create(ID, 1)).is_err());
    store.set_sync(false).unwrap();
    store.register_desktop(proof()).unwrap();
    let before = view(&store);
    store.register_desktop(proof()).unwrap();
    drop(store);

    let reopened = home.store();
    assert_eq!(view(&reopened), before);
    assert_eq!(before["desktopRegistered"], true);
    assert_eq!(before["syncEnabled"], false);
    reopened.mutate(A, create(ID, 2)).unwrap();
    assert!(reopened.poll_request(&target).unwrap().is_none());
    assert!(matches!(
        reopened
            .serve(
                &target,
                SyncRequest {
                    owner: proof(),
                    known: None,
                    page: None,
                },
                &owner_keys()
            )
            .unwrap(),
        SyncReply::Disabled
    ));
    reopened.set_sync(true).unwrap();
    assert!(
        matches!(reopened.serve(&target, SyncRequest { owner: proof(), known: None, page: None }, &owner_keys()).unwrap(),
        SyncReply::Active { entries: Some(rows), .. } if rows.len() == 1)
    );
}

#[test]
fn mutations_are_cas_checked_and_exact_replays_survive_restart() {
    let home = Home::new();
    let store = home.store();
    store.register_desktop(proof()).unwrap();
    let op = create(ID, 1);
    store.mutate(A, op.clone()).unwrap();
    let original = view(&store);
    let revision = original["identities"][0]["revision"].as_i64().unwrap();
    drop(store);
    let store = home.store();
    store.mutate(A, op).unwrap();
    assert_eq!(view(&store), original);
    let refusal = |op| {
        store
            .mutate(A, op)
            .unwrap_err()
            .downcast::<super::Fault>()
            .unwrap()
            .1
    };
    assert_eq!(refusal(create("11111111", 1)), "mutation_conflict");
    assert_eq!(
        refusal(edit(ID, 2, 0, Some("Other"), None)),
        "revision_conflict"
    );

    store
        .mutate(A, edit(ID, 2, revision, Some("Renamed"), None))
        .unwrap();
    assert_eq!(view(&store)["identities"][0]["name"], "Renamed");
    assert_eq!(
        refusal(Mutation::Delete {
            mutation_id: format!("{:032x}", 3),
            id: "default".into(),
            expected_revision: 0
        }),
        "default_identity"
    );
    assert!(serde_json::from_value::<Mutation>(json!({
        "kind":"create", "id":ID, "mutationId":format!("{:032x}", 4), "name":"Work",
        "color":"teal", "password":"excluded"
    }))
    .is_err());
}

#[test]
fn directory_merges_each_field_and_receipts_follow_durable_application() {
    let left = Home::new();
    let right = Home::new();
    let a = left.store();
    let b = right.store();
    a.register_desktop(proof()).unwrap();
    b.register_desktop(proof()).unwrap();
    let (pa, pb) = (peer(A), peer(B));
    a.mutate(A, create(ID, 1)).unwrap();
    pull(&a, &b, &pa, &pb);
    let projected = serde_json::to_value(a.view(&[(pb.clone(), true)]).unwrap()).unwrap();
    assert!(projected["peers"][0]["confirmedRevision"].is_null());
    pull(&a, &b, &pa, &pb);
    let projected = serde_json::to_value(a.view(&[(pb.clone(), true)]).unwrap()).unwrap();
    assert_eq!(projected["peers"][0]["state"], "synced");
    assert_eq!(
        projected["peers"][0]["confirmedRevision"],
        projected["revision"]
    );
    let mut new_pair = pb.clone();
    new_pair.inbound_token_sha256 = "changed".into();
    assert!(
        serde_json::to_value(a.view(&[(new_pair, true)]).unwrap()).unwrap()["peers"][0]
            ["confirmedRevision"]
            .is_null()
    );

    let ar = view(&a)["identities"][0]["revision"].as_i64().unwrap();
    let br = view(&b)["identities"][0]["revision"].as_i64().unwrap();
    a.mutate(A, edit(ID, 2, ar, Some("Renamed"), None)).unwrap();
    b.mutate(
        B,
        edit(
            ID,
            3,
            br,
            None,
            Some(Color::try_from("pink".to_owned()).unwrap()),
        ),
    )
    .unwrap();
    pull(&b, &a, &pb, &pa);
    pull(&a, &b, &pa, &pb);
    for store in [&a, &b] {
        let record = &view(store)["identities"][0];
        assert_eq!(record["name"], "Renamed");
        assert_eq!(record["color"], "pink");
    }
}

#[test]
fn look_and_color_validate_and_merge_without_overwriting_other_fields() {
    for color in [
        "teal", "violet", "orange", "indigo", "pink", "slate", "cyan", "sky", "blue", "fuchsia",
        "amber", "yellow", "lime", "stone", "#09aef2",
    ] {
        let parsed = serde_json::from_value::<Color>(json!(color)).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), json!(color));
    }
    for color in ["red", "#FF00ff", "abcdef", "#abc", "#abcdef00", "#zzzzzz"] {
        assert!(serde_json::from_value::<Color>(json!(color)).is_err());
    }

    let left = Home::new();
    let right = Home::new();
    let a = left.store();
    let b = right.store();
    a.register_desktop(proof()).unwrap();
    b.register_desktop(proof()).unwrap();
    let (pa, pb) = (peer(A), peer(B));
    let update = |nonce: u32, revision: i64, look: Value| {
        json!({
            "kind":"update", "id":"default", "mutationId":format!("{nonce:032x}"),
            "expectedRevision":revision, "look":look,
        })
    };
    for invalid in [
        json!({"kind":"image","image":"ignored"}),
        json!({"kind":"icon","icon":"invalid icon"}),
        json!({"kind":"icon","icon":"a".repeat(33)}),
        json!({"kind":"initial","icon":"also-invalid"}),
    ] {
        let op = update(1, 0, invalid);
        assert!(
            serde_json::from_value::<Mutation>(op.clone()).map_or(true, |op| !op.valid()),
            "accepted {op}"
        );
    }
    let create_default = json!({
        "kind":"update", "id":"default", "mutationId":format!("{:032x}", 1),
        "expectedRevision":0, "name":"Personal", "color":"#09aef2",
    });
    let op: Mutation = serde_json::from_value(create_default).unwrap();
    assert!(
        serde_json::to_value(&op).unwrap().get("look").is_none(),
        "legacy mutation digest shape"
    );
    a.mutate(A, op).unwrap();
    assert!(view(&a)["identities"][0].get("look").is_none());
    pull(&a, &b, &pa, &pb);
    let ar = view(&a)["identities"][0]["revision"].as_i64().unwrap();
    let br = view(&b)["identities"][0]["revision"].as_i64().unwrap();
    let icon = Look::Icon {
        icon: "briefcase-2".into(),
    };
    let icon_json = serde_json::to_value(icon).unwrap();
    let op = serde_json::from_value(update(2, ar, icon_json.clone())).unwrap();
    a.mutate(A, op).unwrap();
    let color = Color::try_from("cyan".to_owned()).unwrap();
    b.mutate(B, edit("default", 3, br, Some("Renamed"), Some(color)))
        .unwrap();
    pull(&b, &a, &pb, &pa);
    pull(&a, &b, &pa, &pb);
    for store in [&a, &b] {
        let row = &view(store)["identities"][0];
        assert_eq!(row["name"], "Renamed");
        assert_eq!(row["color"], "cyan");
        assert_eq!(row["look"], icon_json);
    }
    let ar = view(&a)["identities"][0]["revision"].as_i64().unwrap();
    let initial = json!({"kind":"initial"});
    a.mutate(
        A,
        serde_json::from_value(update(4, ar, initial.clone())).unwrap(),
    )
    .unwrap();
    pull(&b, &a, &pb, &pa);
    pull(&a, &b, &pa, &pb);
    for store in [&a, &b] {
        let row = &view(store)["identities"][0];
        assert_eq!(row["color"], "cyan");
        assert_eq!(row["look"], initial);
    }
}

#[test]
fn bad_snapshot_does_not_ack_or_change_directory() {
    let home = Home::new();
    let store = home.store();
    store.register_desktop(proof()).unwrap();
    let source = peer(B);
    let before = view(&store);
    let bad: SyncReply = serde_json::from_value(json!({"state":"active","owner":proof(),
        "cursor":{"epoch":"b".repeat(32), "revision":1},
        "entries":[{"id":"default", "data":{"state":"deleted"}}]}))
    .unwrap();
    assert!(store.accept(&source, &proof(), bad).is_err());
    assert!(store
        .poll_request(&source)
        .unwrap()
        .unwrap()
        .known
        .is_none());
    assert_eq!(view(&store), before);
}

#[test]
fn oversized_replica_can_edit_delete_and_ack_every_page() {
    let left = Home::new();
    let right = Home::new();
    let a = left.store();
    let mut b = right.store();
    a.register_desktop(proof()).unwrap();
    b.register_desktop(proof()).unwrap();
    let (pa, pb) = (peer(A), peer(B));
    for index in 1..=90 {
        a.mutate(A, create(&format!("{index:08x}"), index)).unwrap();
    }
    for index in 101..=160 {
        b.mutate(B, create(&format!("{index:08x}"), index)).unwrap();
    }

    assert!(!pull(&a, &b, &pa, &pb));
    assert_eq!(view(&b)["identities"].as_array().unwrap().len(), 150);
    assert!(pull(&b, &a, &pb, &pa));
    assert!(a.poll_request(&pb).unwrap().unwrap().known.is_none());
    assert!(!pull(&b, &a, &pb, &pa));
    assert_eq!(view(&a)["identities"].as_array().unwrap().len(), 150);
    assert_eq!(
        serde_json::to_value(a.view(&[(pb.clone(), true)]).unwrap()).unwrap()["peers"][0]["state"],
        "limit",
    );
    let overflow_id = format!("{:08x}", 161);
    let fault = a.mutate(A, create(&overflow_id, 161)).unwrap_err();
    assert_eq!(
        fault.downcast_ref::<super::Fault>().unwrap().1,
        "browser_identity_limit"
    );

    let id = "000000a0"; // Last page at 150 rows.
    let revision = view(&a)["identities"].as_array().unwrap().last().unwrap()["revision"]
        .as_i64()
        .unwrap();
    a.mutate(A, edit(id, 300, revision, Some("Renamed"), None))
        .unwrap();
    let revision = view(&a)["identities"].as_array().unwrap().last().unwrap()["revision"]
        .as_i64()
        .unwrap();
    a.mutate(
        A,
        Mutation::Delete {
            mutation_id: format!("{:032x}", 301),
            id: id.into(),
            expected_revision: revision,
        },
    )
    .unwrap();
    assert_eq!(
        view(&a)["deleted"][0]["requiresLocalCleanupConfirmation"],
        false
    );

    assert!(pull(&a, &b, &pa, &pb));
    let previous_ack = b.poll_request(&pa).unwrap().unwrap().known;
    drop(b);
    b = right.store();
    assert!(b.poll_request(&pa).unwrap().unwrap().page.is_some());
    assert!(!pull(&a, &b, &pa, &pb));
    assert_ne!(b.poll_request(&pa).unwrap().unwrap().known, previous_ack);
    assert_eq!(
        view(&b)["deleted"][0]["requiresLocalCleanupConfirmation"],
        true
    );
    assert_eq!(view(&b)["deleted"][0]["id"], id);
}

#[test]
fn lifetime_creation_cap_does_not_drop_remote_tombstones() {
    let left = Home::new();
    let right = Home::new();
    let a = left.store();
    let b = right.store();
    a.register_desktop(proof()).unwrap();
    b.register_desktop(proof()).unwrap();
    let (pa, pb) = (peer(A), peer(B));

    a.mutate(A, create("ffffffff", 1)).unwrap();
    let cursor = Cursor {
        epoch: "a".repeat(32),
        revision: 1,
    };
    let ids = (0..MAX_ENTRIES + 1)
        .map(|id| format!("{id:08x}"))
        .collect::<Vec<_>>();
    let pages = ids.chunks(PAGE_SIZE).len();
    for (index, page) in ids.chunks(PAGE_SIZE).enumerate() {
        let next_after = (index + 1 < pages).then(|| page.last().unwrap().clone());
        let entries = page
            .iter()
            .cloned()
            .map(|id| WireEntry {
                id,
                data: Entry::Deleted,
            })
            .collect();
        a.accept(
            &pb,
            &proof(),
            SyncReply::Active {
                owner: proof(),
                cursor: cursor.clone(),
                entries: Some(entries),
                next_after,
            },
        )
        .unwrap();
    }
    assert_eq!(
        view(&a)["deleted"].as_array().unwrap().len(),
        MAX_ENTRIES + 1
    );
    assert_eq!(a.poll_request(&pb).unwrap().unwrap().known, Some(cursor));
    let fault = a.mutate(A, create("ffffeeee", 2)).unwrap_err();
    assert_eq!(
        fault.downcast_ref::<super::Fault>().unwrap().1,
        "browser_identity_limit"
    );
    let revision = view(&a)["identities"][0]["revision"].as_i64().unwrap();
    a.mutate(
        A,
        Mutation::Delete {
            mutation_id: format!("{:032x}", 3),
            id: "ffffffff".into(),
            expected_revision: revision,
        },
    )
    .unwrap();
    while pull(&a, &b, &pa, &pb) {}
    assert_eq!(
        view(&b)["deleted"].as_array().unwrap().len(),
        MAX_ENTRIES + 2
    );
    assert!(b.poll_request(&pa).unwrap().unwrap().known.is_some());
}

#[test]
fn excessive_peer_clock_does_not_poison_edits_or_block_tombstones() {
    let home = Home::new();
    let store = home.store();
    store.register_desktop(proof()).unwrap();
    store.mutate(A, create(ID, 1)).unwrap();
    let source = peer(B);
    let bad: SyncReply = serde_json::from_value(json!({
        "state":"active", "owner":proof(), "cursor":{"epoch":"b".repeat(32), "revision":1},
        "entries":[
            {"id":"11111111", "data":{"state":"present",
                "name":{"stamp":{"clock":MAX_COUNTER,"instanceId":B},"value":"Bad clock"},
                "color":{"stamp":{"clock":1,"instanceId":B},"value":"teal"}}},
            {"id":"22222222","data":{"state":"deleted"}}
        ]
    }))
    .unwrap();
    assert!(!store.accept(&source, &proof(), bad).unwrap());
    let state = serde_json::to_value(store.view(&[(source.clone(), true)]).unwrap()).unwrap();
    assert_eq!(state["peers"][0]["state"], "clock");
    assert_eq!(state["deleted"][0]["id"], "22222222");
    assert!(store
        .poll_request(&source)
        .unwrap()
        .unwrap()
        .known
        .is_none());
    let rev = state["identities"][0]["revision"].as_i64().unwrap();
    store
        .mutate(A, edit(ID, 2, rev, Some("Still editable"), None))
        .unwrap();
    assert_eq!(view(&store)["identities"][0]["name"], "Still editable");
}

#[test]
fn diverging_from_a_database_backup_does_not_reuse_a_cursor() {
    let left = Home::new();
    let right = Home::new();
    let mut a = left.store();
    let b = right.store();
    a.register_desktop(proof()).unwrap();
    b.register_desktop(proof()).unwrap();
    let (pa, pb) = (peer(A), peer(B));
    a.mutate(A, create(ID, 1)).unwrap();
    let revision = view(&a)["identities"][0]["revision"].as_i64().unwrap();
    drop(a);

    let db = left.0.join(crate::store::domain::BROWSER_IDENTITIES.path);
    let backup = left.0.join("fixture-backup.sqlite3");
    std::fs::copy(&db, &backup).unwrap();
    a = left.store();
    a.mutate(A, edit(ID, 2, revision, Some("A before restore"), None))
        .unwrap();
    assert!(!pull(&a, &b, &pa, &pb));
    assert!(!pull(&a, &b, &pa, &pb));
    let before = b.poll_request(&pa).unwrap().unwrap().known.unwrap();
    drop(a);

    std::fs::copy(&backup, &db).unwrap();
    a = left.store();
    a.mutate(A, edit(ID, 3, revision, Some("Z after restore"), None))
        .unwrap();
    assert!(!pull(&a, &b, &pa, &pb));
    let after = b.poll_request(&pa).unwrap().unwrap().known.unwrap();
    assert_eq!(before.revision, after.revision);
    assert_ne!(before.epoch, after.epoch);
    assert_eq!(view(&b)["identities"][0]["name"], "Z after restore");
}

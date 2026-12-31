//! Distinguish a missing admission proof from the host lifecycle lock.
//! Only the former should force a busy response on the new owner path.

use super::{auto, daemon, name, owner_ingress, Kind, World, WorldSpec, STRICT, T};
use rusqlite::{Connection, OpenFlags};
use serde_json::json;

pub(super) fn world(name: &str, spec: WorldSpec) -> World {
    let home = daemon::PrivateHome::create(name);
    seed(&home);
    World::start_in(name, spec, home)
}

pub(super) fn seed(home: &daemon::PrivateHome) {
    // Seed real Ask metadata before the child starts. A genuinely empty
    // store is an admissible snapshot, and a no-op would create no row.
    let root = home.config_dir.join("runtime/management-v2");
    cutex::asks::store::AskStore::at(root)
        .with_state(|s| s.next_seq += 1)
        .unwrap();
}

// Both short admission probes use a zero busy timeout. Keep the two
// databases open after a real read to avoid last-close / WAL reopen races
// at startup. Neither reader holds a transaction, freezes the view or
// prevents the child from committing a new pause.
pub(super) fn ready_readers(w: &World) -> [Connection; 2] {
    let open = |file: &str| {
        Connection::open_with_flags(
            w.daemon.home.config_dir.join(file),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap()
    };
    let sessions = open("cutex-sessions.sqlite3");
    let version: i64 = sessions
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert!(version > 0);
    let asks = open("runtime/management-v2/management-state.sqlite3");
    let verified: bool = asks
        .query_row(
            "SELECT verified FROM hot_store_meta WHERE store='asks'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(verified);
    [sessions, asks]
}

// Like user_input::idle_owner_image_ignores_authority_fence_and_retries_unverified_views.
// No SQLite writer or OS lock survives the update. Do not alter the
// snapshot contents, and never bless a different generation on release.
#[must_use]
pub(super) struct Unverified {
    db: Connection,
    generation: i64,
}

pub(super) fn defer(w: &World) -> Unverified {
    let home = &w.daemon.home;
    assert!(home.root.join(".cutex-test-private-home").is_file());
    assert!(!home.config_dir.join("runtime/asks/asks-v1.json").exists());
    let path = home
        .config_dir
        .join("runtime/management-v2/management-state.sqlite3");
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    let generation = db.query_row(
        "UPDATE hot_store_meta SET verified=0 WHERE store='asks' AND verified=1 RETURNING generation",
        [], |row| row.get(0),
    ).expect("expected a verified private Ask snapshot");
    Unverified { db, generation }
}

impl Unverified {
    pub(super) fn restore(self) {
        let changed = self.db.execute(
            "UPDATE hot_store_meta SET verified=1 WHERE store='asks' AND verified=0 AND generation=?1",
            [self.generation],
        ).unwrap();
        assert_eq!(changed, 1, "private Ask snapshot changed under the test");
    }
}

// queue/list also reads Ask admission and must reject our deliberately
// unverified snapshot. Check the same durable queue pause independently.
pub(super) fn assert_queue_unpaused(w: &World) {
    let root = w.daemon.home.config_dir.join("runtime/management-v2");
    assert!(root.join("owner-input.sqlite3").is_file());
    let queue = cutex::management::v2::user_input::UserInputRepository::open(root).unwrap();
    assert!(queue.pause_state(w.sid(0)).unwrap().is_none());
}

pub(super) fn assert_unsent(w: &World, ids: &[&str]) {
    let sent = owner_ingress::sent(w, 0);
    for id in ids {
        assert!(
            !sent.iter().any(|x| x == *id),
            "{id} sent without a verified snapshot: {sent:?}"
        );
        assert!(
            !w.trace()
                .path(id)
                .iter()
                .any(|label| label.starts_with("sending")),
            "{id} entered sending"
        );
    }
}

// Hold the same file and exclusive lock as AgentManagementStore::lock_mutations.
// A distinct paused session must remain blocked even while the live one
// starts and steers. Keep the lock until the positive and negative checks
// have both completed, then explicitly resume the paused session.
pub(super) fn authority(kind: Kind) {
    let w = world(
        &name("idle-busy-authority", kind),
        WorldSpec::new(&[kind, kind])
            .persistent(1)
            .script(1, auto(300)),
    );
    w.daemon.wait_active_turn(w.sid(0), false, T);
    let pause = w
        .daemon
        .cutex(w.sid(1), "cutex/agent/pause", json!({}))
        .unwrap();
    assert_eq!(pause["changed"], true);
    let _readers = ready_readers(&w);
    let path = w
        .daemon
        .home
        .config_dir
        .join("runtime/agent-management/v1/agent-management-mutation-v1.lock");
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    fs2::FileExt::lock_exclusive(&lock).unwrap();
    let paused = w
        .submit(
            1,
            "paused-owner",
            "auto",
            owner_ingress::desktop_options(true),
        )
        .unwrap();
    assert_eq!(paused["disposition"], "received");
    w.wait_state("paused-owner", "waiting{paused}", T);

    let ids = ["r328-start", "new-steer", "classic-steer"];
    let first = w
        .submit(0, ids[0], "auto", owner_ingress::desktop_options(false))
        .unwrap();
    assert_eq!(first["heldBy"], "ownerIngress");
    w.fake(0).wait_call("turn/start", 1, T);
    owner_ingress::handed_off(&w, 0, ids[0]);
    w.daemon.wait_active_turn(w.sid(0), true, T);
    let second = w
        .submit(0, ids[1], "auto", owner_ingress::desktop_options(true))
        .unwrap();
    assert_eq!(second["disposition"], "received");
    w.fake(0).wait_call("turn/steer", 1, T);
    owner_ingress::handed_off(&w, 0, ids[1]);
    let third = w
        .submit(0, ids[2], "auto", json!({"allowHeld":false}))
        .unwrap();
    super::legacy_receipts::receipt(&third, ids[2]);
    super::legacy_receipts::dispatched(&w, ids[2], "steered");
    w.fake(0).wait_call("turn/steer", 2, T);
    assert_eq!(owner_ingress::sent(&w, 0), ids);
    assert!(owner_ingress::sent(&w, 1).is_empty());
    w.fake(0).complete("completed");
    for id in ids {
        w.wait_state(id, "inContext", T);
    }
    assert_eq!(w.input_record(1, "paused-owner")["reason"], "paused");
    assert!(owner_ingress::sent(&w, 1).is_empty());
    drop(lock);
    assert!(owner_ingress::sent(&w, 1).is_empty());
    w.daemon
        .cutex(w.sid(1), "cutex/agent/resume", json!({}))
        .unwrap();
    w.wait_state("paused-owner", "inContext", T);
    assert_eq!(owner_ingress::sent(&w, 1), ["paused-owner"]);
    assert_eq!(owner_ingress::sent(&w, 0), ids);
    let t = w.finish(STRICT);
    for id in ids.into_iter().chain(["paused-owner"]) {
        let path = t.path(id);
        assert!(
            !path.iter().any(|label| label.contains("hostBusy")),
            "{id}: {path:?}"
        );
        assert!(
            !t.entries.iter().any(|event| {
                let params = &event.payload["params"];
                params["clientUserMessageId"] == id
                    && (params["heldBy"] == "hostBusy" || params["queuedReason"] == "hostBusy")
            }),
            "{id}: busy event under authority"
        );
    }
}

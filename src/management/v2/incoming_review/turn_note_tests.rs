//! A private Bus and review database. No environment or process-wide hook.
use super::*;
use crate::management::v2::agent_bus_state::{
    capture_events, AgentBusMessageRepository, AgentBusQueuedMessage,
};
use std::cell::RefCell;
use std::sync::mpsc::{channel, Receiver, Sender as Signal};

struct Gate {
    busy: Signal<()>,
    resume: Receiver<bool>,
}

thread_local! {
    static PRIVATE: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
    static GATE: RefCell<Option<Gate>> = const { RefCell::new(None) };
}

pub(super) fn private_store() -> Option<Store> {
    PRIVATE.with(|path| path.borrow().clone().map(Store::at))
}

pub(super) fn watch_writer(db: &mut Connection) -> rusqlite::Result<()> {
    if GATE.with(|slot| slot.borrow().is_some()) {
        db.busy_handler(Some(|_| GATE.with(|slot| {
            let Some(gate) = slot.borrow_mut().take() else { return false };
            gate.busy.send(()).is_ok()
                && gate.resume.recv_timeout(Duration::from_secs(12)).unwrap_or(false)
        })))?;
    }
    Ok(())
}

fn peer_note(to: &str, id: &str) -> AgentBusQueuedMessage {
    AgentBusQueuedMessage {
        owner_cutex_session_id: to.into(),
        message_id: id.into(),
        from_cutex_session_id: None,
        to_cutex_session_id: to.into(),
        from_runtime_agent_id: None,
        to_runtime_agent_id: None,
        delivery_mode: "passive".into(),
        content: id.into(),
        queued_at: chrono::Utc::now(),
        canonical_envelope: serde_json::from_value(json!({
            "id": id, "from": "worker@alpha", "to": to, "toCutexSessionId": to,
            "content": id, "deliveryMode": "passive", "triggerTurn": false,
            "createdAtEpochSecs": 1760000000, "senderKind": "agent",
            "controlType": crate::agent_bus::peer_tell::CONTROL_TYPE,
            "controlPayload": {"peerId":"ci-0123456789abcdef0123456789abcdef",
                "host":"alpha","senderId":"cutex.remote","senderName":"worker","tellId":id},
            "externalMessageId": id
        })).unwrap(),
        semantic_sha256: crate::role_revision::sha256_bytes(id.as_bytes()).as_str().into(),
    }
}

const TO: &str = "cutex.11111111-1111-4111-8111-111111111111";
const OTHER: &str = "cutex.22222222-2222-4222-8222-222222222222";

#[test]
fn turn_review_wait_releases_bus_and_reselects_after_rule_change() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!("turn-review-{}", revision()));
    let repo = AgentBusMessageRepository::open(&root)?;
    let store = Store::at(root.join("review.sqlite3"));
    store.set_hold(TO, &HoldRequest {
        mode: Mode::Off, sender: None, action_id: revision(), expected_revision: "0".into(),
    })?;
    assert!(repo.record_queued_isolated(peer_note(TO, "peer-a"))?);
    assert!(repo.record_queued_isolated(peer_note(TO, "peer-b"))?);
    let mut writer = store.connect(false)?.unwrap();
    let tx = writer.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let hold = Hold { mode: Mode::All, sender: None, revision: revision() };
    assert_eq!(tx.execute("UPDATE incoming_hold SET body=?1 WHERE session=?2",
        params![serde_json::to_string(&hold)?, TO])?, 1);

    let (busy, blocked) = channel();
    let (resume, retry) = channel();
    let (committed, finished) = channel();
    let (progress, ids) = std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            PRIVATE.with(|path| *path.borrow_mut() = Some(store.path.clone()));
            GATE.with(|slot| *slot.borrow_mut() = Some(Gate { busy, resume: retry }));
            repo.unsubmitted_note_ids(TO)
        });
        blocked.recv_timeout(Duration::from_secs(8)).expect("review did not encounter SQLite BUSY");
        let other = scope.spawn(|| {
            assert!(repo.record_queued_isolated(peer_note(OTHER, "peer-c")).unwrap());
            let (delivered, _) = capture_events(|| repo.record_context_injected(TO, "peer-b", "turn"));
            assert!(delivered.unwrap());
            committed.send(()).unwrap();
        });
        let progress = finished.recv_timeout(Duration::from_secs(3)).is_ok();
        tx.commit().unwrap();
        resume.send(true).unwrap();
        other.join().unwrap();
        (progress, reader.join().unwrap().unwrap())
    });
    assert!(progress, "unrelated Bus commit blocked by the review writer");
    assert!(ids.is_empty(), "newly held or delivered input must not be submitted");
    assert_eq!(store.pending_count(TO)?, 1);
    assert!(store.is_blocked(TO, "peer-a")?);
    assert!(!store.is_blocked(TO, "peer-b")?);
    drop((writer, repo));
    std::fs::remove_dir_all(root)?;
    Ok(())
}

fn lookup(repo: &AgentBusMessageRepository, store: &Store) -> anyhow::Result<Vec<String>> {
    std::thread::scope(|scope| scope.spawn(|| {
        PRIVATE.with(|path| *path.borrow_mut() = Some(store.path.clone()));
        repo.unsubmitted_note_ids(TO)
    }).join().unwrap())
}

#[test]
fn turn_review_keeps_order_and_never_downgrades_a_poll_claim() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!("turn-review-{}", revision()));
    let repo = AgentBusMessageRepository::open(&root)?;
    let store = Store::at(root.join("review.sqlite3"));
    assert!(lookup(&repo, &store)?.is_empty());
    let late = peer_note(TO, "a-late");
    let mut early = peer_note(TO, "z-early");
    early.queued_at = late.queued_at - chrono::Duration::seconds(3);
    repo.record_queued_isolated(late)?;
    repo.record_queued_isolated(early)?;
    assert_eq!(lookup(&repo, &store)?, ["z-early", "a-late"]);
    assert!(!store.path.exists());
    store.set_hold(TO, &HoldRequest {
        mode: Mode::Off, sender: None, action_id: revision(), expected_revision: "0".into(),
    })?;
    assert_eq!(lookup(&repo, &store)?, ["z-early", "a-late"]);
    let source = repo.incoming_poll_source(TO, "z-early")?.unwrap();
    assert!(!store.capture_with_claim(TO, source, true)?);
    store.set_hold(TO, &HoldRequest {
        mode: Mode::All, sender: None, action_id: revision(), expected_revision: store.hold(TO)?.revision,
    })?;
    let db = store.connect(false)?.unwrap();
    for _ in 0..2 {
        assert_eq!(lookup(&repo, &store)?, ["z-early"]);
        let claimed = read_item(&db, TO, "z-early")?.unwrap();
        assert_eq!(claimed.status, Status::PossiblyRead);
        assert_eq!(claimed.source.read_evidence, ReadEvidence::Uncertain);
        assert_eq!(store.pending_count(TO)?, 1);
        assert_eq!(store.page(TO, 0, 10)?.0.len(), 2);
    }
    drop((db, repo));
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn turn_review_writer_failure_never_grants_delivery() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!("turn-review-{}", revision()));
    let repo = AgentBusMessageRepository::open(&root)?;
    let store = Store::at(root.join("review.sqlite3"));
    store.set_hold(TO, &HoldRequest {
        mode: Mode::All, sender: None, action_id: revision(), expected_revision: "0".into(),
    })?;
    repo.record_queued_isolated(peer_note(TO, "peer-busy"))?;
    let mut writer = store.connect(false)?.unwrap();
    let tx = writer.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (busy, blocked) = channel();
    let (resume, retry) = channel();
    let result = std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            PRIVATE.with(|path| *path.borrow_mut() = Some(store.path.clone()));
            GATE.with(|slot| *slot.borrow_mut() = Some(Gate { busy, resume: retry }));
            repo.unsubmitted_note_ids(TO)
        });
        blocked.recv_timeout(Duration::from_secs(8)).unwrap();
        resume.send(false).unwrap();
        reader.join().unwrap()
    });
    let error = result.unwrap_err();
    assert_eq!(error.downcast_ref::<rusqlite::Error>().and_then(|e| e.sqlite_error_code()),
        Some(rusqlite::ErrorCode::DatabaseBusy));
    tx.rollback()?;
    assert_eq!(store.pending_count(TO)?, 0);
    assert!(lookup(&repo, &store)?.is_empty());
    assert_eq!(store.pending_count(TO)?, 1);
    drop((writer, repo));
    std::fs::remove_dir_all(root)?;
    Ok(())
}

use super::*;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread;

const LIMIT: Duration = Duration::from_secs(5);

pub(super) struct Gate {
    point: &'static str,
    entered: Sender<()>,
    resume: Receiver<Result<(), CatalogError>>,
}

impl Shared {
    fn block(&self, point: &'static str) -> (Receiver<()>, Sender<Result<(), CatalogError>>) {
        let (entered, wait) = channel();
        let (release, resume) = channel();
        *self.gate.lock().unwrap() = Some(Gate { point, entered, resume });
        (wait, release)
    }

    pub(super) fn pause(&self, point: &str) -> Result<(), CatalogError> {
        let gate = self.gate.lock().unwrap().take_if(|gate| gate.point == point);
        if let Some(gate) = gate {
            gate.entered.send(()).unwrap();
            return gate.resume.recv_timeout(LIMIT).unwrap();
        }
        Ok(())
    }
}

// A different account must complete while a same-account retry is still
// queued. The latter must not even spawn until the previous child is gone.
fn contenders(manager: &Arc<LoginManager>, shared: &Shared) -> thread::JoinHandle<()> {
    let before = shared.spawns.load(Ordering::SeqCst);
    let (tx, rx) = channel();
    let same = Arc::clone(manager);
    let queued = thread::spawn(move || {
        tx.send(()).unwrap();
        same.login_api_key("p1", &target("p1"), &ApiKey("new-fake".into()))
            .unwrap();
    });
    rx.recv_timeout(LIMIT).unwrap();
    let other = Arc::clone(manager);
    let (tx, rx) = channel();
    thread::spawn(move || tx.send(other.logout("p2", &target("p2"))).unwrap());
    rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
    thread::sleep(Duration::from_millis(60));
    assert_eq!(shared.spawns.load(Ordering::SeqCst), before + 1);
    assert!(!queued.is_finished());
    queued
}

#[test]
fn spawn_and_rpc_do_not_block_unrelated_accounts() {
    for (op, point, failure) in [
        ("chat", "spawn", Some(CatalogError::Launch("failed".into()))),
        ("chat", "account/login/start", None),
        ("api", "spawn", Some(CatalogError::Launch("failed".into()))),
        (
            "api",
            "account/login/start",
            Some(CatalogError::Rpc {
                method: "account/login/start".into(),
                error: RpcError {
                    code: -32600,
                    message: "denied fake-secret".into(),
                    data: None,
                },
            }),
        ),
        (
            "api",
            "account/login/start",
            Some(CatalogError::Timeout {
                method: "account/login/start".into(),
            }),
        ),
        ("api", "hook", None),
        ("logout", "spawn", Some(CatalogError::Launch("failed".into()))),
        (
            "logout",
            "account/logout",
            Some(CatalogError::Transport("closed".into())),
        ),
    ] {
        let (manager, shared, _) = manager_with(Duration::from_secs(60));
        if op == "logout" {
            shared.replies.lock().unwrap().push_back(chatgpt_reply("old"));
            manager.start_chatgpt("p1", &target("p1")).unwrap();
        } else if op == "chat" && point != "spawn" {
            shared.replies.lock().unwrap().push_back(chatgpt_reply("chat"));
        }
        let (entered, release) = shared.block(point);
        let m = Arc::clone(&manager);
        let first = thread::spawn(move || match op {
            "chat" => m.start_chatgpt("p1", &target("p1")),
            "api" => m.login_api_key("p1", &target("p1"), &ApiKey("fake-secret".into())),
            _ => m.logout("p1", &target("p1")).map(|_| Value::Null),
        });
        entered.recv_timeout(LIMIT).unwrap();
        if op == "logout" {
            assert_eq!(manager.status("p1", "old").unwrap()["status"], "canceled");
            assert_eq!(shared.live.load(Ordering::SeqCst), usize::from(point != "spawn"));
        }
        let queued = contenders(&manager, &shared);
        release.send(failure.clone().map_or(Ok(()), Err)).unwrap();
        let result = first.join().unwrap();
        assert!(!format!("{result:?}").contains("fake-secret"));
        match failure {
            Some(CatalogError::Launch(_)) => {
                assert!(matches!(result, Err(LoginError::Unavailable(_))))
            }
            Some(CatalogError::Rpc { .. }) => assert_eq!(result.unwrap()["status"], "failed"),
            Some(_) => assert!(matches!(result, Err(LoginError::Failed(_)))),
            None => assert!(result.is_ok()),
        }
        queued.join().unwrap();
        assert!(manager.active("p1").is_none());
        assert_eq!(shared.live.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn slow_cancel_has_one_winner_and_fences_relogin_until_reaped() {
    for ttl in [Duration::ZERO, Duration::from_secs(60)] {
        let (manager, shared, successes) = manager_with(ttl);
        let (entered, release) = shared.block("account/login/cancel");
        shared.replies.lock().unwrap().push_back(chatgpt_reply("old"));
        manager.start_chatgpt("p1", &target("p1")).unwrap();
        let m = Arc::clone(&manager);
        let manual = (!ttl.is_zero()).then(|| thread::spawn(move || m.cancel("p1", "old").unwrap()));
        entered.recv_timeout(LIMIT).unwrap();
        assert!(manager.cancel("p2", "old").is_none());
        let (changed, view) = manager.cancel("p1", "old").unwrap();
        assert!(!changed);
        assert_eq!(view["status"], if ttl.is_zero() { "failed" } else { "canceled" });
        let queued = contenders(&manager, &shared);
        release.send(Err(CatalogError::Transport("closed".into()))).unwrap();
        if let Some(manual) = manual {
            assert!(manual.join().unwrap().0);
        }
        queued.join().unwrap();
        assert_eq!(manager.status("p1", "old").unwrap(), view);
        assert_eq!(
            shared
                .log
                .lock()
                .unwrap()
                .iter()
                .filter(|(method, _)| method == "account/login/cancel")
                .count(),
            1
        );
        assert_eq!(shared.live.load(Ordering::SeqCst), 0);
        assert_eq!(
            successes.lock().unwrap().as_slice(),
            &[("p1".into(), LoginKind::ApiKey)]
        );
    }
}

#[test]
fn late_poll_success_cannot_revive_canceled_login_or_reuse_id() {
    let (manager, shared, successes) = manager_with(Duration::from_secs(60));
    let (entered, release) = shared.block("poll");
    shared.replies.lock().unwrap().push_back(chatgpt_reply("old"));
    manager.start_chatgpt("p1", &target("p1")).unwrap();
    entered.recv_timeout(LIMIT).unwrap();
    let m = Arc::clone(&manager);
    let cancel = thread::spawn(move || m.cancel("p1", "old").unwrap());
    wait_until(|| manager.status("p1", "old").unwrap()["status"] == "canceled");
    shared.notifications.lock().unwrap().push_back((
        "account/login/completed".into(),
        Some(json!({"loginId":"old","success":true})),
    ));
    release.send(Ok(())).unwrap();
    assert!(cancel.join().unwrap().0);
    assert!(successes.lock().unwrap().is_empty());
    shared.replies.lock().unwrap().push_back(chatgpt_reply("old"));
    assert!(matches!(
        manager.start_chatgpt("p2", &target("p2")),
        Err(LoginError::Failed(_))
    ));
    assert!(manager.status("p2", "old").is_none());
    assert_eq!(manager.status("p1", "old").unwrap()["status"], "canceled");
    assert_eq!(shared.live.load(Ordering::SeqCst), 0);
}

#[test]
fn browser_port_and_profile_wait_for_the_start_response() {
    for browser in [false, true] {
        let (manager, shared, _) = manager_with(Duration::from_secs(60));
        let (entered, release) = shared.block("account/login/start");
        shared.replies.lock().unwrap().push_back(chatgpt_reply("old"));
        let m = Arc::clone(&manager);
        let first = thread::spawn(move || m.start_chatgpt("p1", &target("p1")).unwrap());
        entered.recv_timeout(LIMIT).unwrap();
        let m = Arc::clone(&manager);
        let (tx, rx) = channel();
        if browser {
            shared.replies.lock().unwrap().push_back(chatgpt_reply("new"));
        }
        let next = thread::spawn(move || {
            tx.send(()).unwrap();
            if browser {
                m.start_chatgpt("p2", &target("p2")).unwrap();
            } else {
                m.logout("p1", &target("p1")).unwrap();
            }
        });
        rx.recv_timeout(LIMIT).unwrap();
        thread::sleep(Duration::from_millis(60));
        assert_eq!(shared.spawns.load(Ordering::SeqCst), 1);
        assert!(manager.active("p1").is_none());
        release.send(Ok(())).unwrap();
        first.join().unwrap();
        next.join().unwrap();
        assert_eq!(manager.status("p1", "old").unwrap()["status"], "canceled");
        if browser {
            assert_eq!(manager.active("p2").unwrap()["loginId"], "new");
            manager.cancel("p2", "new").unwrap();
        }
        assert_eq!(shared.live.load(Ordering::SeqCst), 0);
    }
}

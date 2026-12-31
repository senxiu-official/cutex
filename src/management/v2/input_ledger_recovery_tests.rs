use super::*;
use super::super::tests::{Fixture, owner_input, t0};

struct OwnerStoresFixture;

impl OwnerStores for OwnerStoresFixture {
    fn queued(&self, _: &str, _: &str) -> anyhow::Result<bool> { Ok(false) }
    fn held(&self, _: &str, _: &str) -> anyhow::Result<bool> { Ok(false) }
    fn native_delivery(&self, session: &str, _: &str) -> anyhow::Result<OwnerDelivery> {
        if session == "a-unreadable" {
            anyhow::bail!("injected owner delivery read failure");
        }
        Ok(OwnerDelivery::Accepted(Some("t1".into())))
    }
}

#[test]
fn restart_advances_past_a_failed_owner_read_and_bounds_its_retry() {
    let fixture = Fixture::new();
    let ledger = &fixture.ledger;
    let started = t0() + chrono::Duration::minutes(1);
    for session in ["a-unreadable", "z-healthy"] {
        ledger.transition(session, "input", Expect::NEW, Next::received().create(owner_input())).unwrap();
        ledger.transition(session, "input", Expect::ANY, Next::sending()).unwrap();
    }
    let read = |session| ledger.get(session, &["input".into()]).unwrap().records.pop().unwrap();
    let mut recovery = RestartRecovery::default();
    let mut reconnect = BTreeSet::new();
    let tick = Instant::now();
    il::capture_events(|| recovery.step(ledger, &OwnerStoresFixture, &mut reconnect, started, Utc::now(), tick));
    assert_eq!(read("a-unreadable").state, InputState::Sending);
    assert_eq!(read("z-healthy").state, InputState::Accepted);
    assert!(recovery.cursor.is_none(), "the page completed");

    for delay in [1, 3, 7, 15, 31] {
        il::capture_events(|| recovery.step(ledger, &OwnerStoresFixture, &mut reconnect, started, Utc::now(),
            tick + Duration::from_secs(delay)));
    }
    let fallback = read("a-unreadable");
    assert_eq!((fallback.state, fallback.reason.as_deref()), (InputState::Uncertain, Some("outcomeUnknown")));
    assert!(recovery.retry.items.is_empty());
}

#[test]
fn loss_rebuild_notifies_healthy_sessions_and_only_repeats_failed_work() {
    let mut work = LossWork::new(5, vec!["bad".into(), "healthy".into()]);
    let tick = Instant::now();
    let mut calls = Vec::new();
    let mut run = |item: &LossItem| {
        calls.push(format!("{item:?}"));
        anyhow::ensure!(item != &LossItem::Owner("bad".into()), "injected owner read failure");
        Ok(())
    };
    work.step(tick, &mut run);
    assert!(!work.done());
    for delay in [1, 3, 7, 15, 31] {
        work.step(tick + Duration::from_secs(delay), &mut run);
    }
    assert!(work.done());
    assert!(work.incomplete, "an exhausted source leaves the durable loss pending");
    assert_eq!(&calls[..5], ["Bus", "Asks", "Owner(\"bad\")", "Owner(\"healthy\")", "Reset(\"healthy\")"]);
    assert_eq!(calls.iter().filter(|call| call.as_str() == "Owner(\"bad\")").count(), MAX_ATTEMPTS as usize);
    assert_eq!(calls.last().unwrap(), "Reset(\"bad\")");
}

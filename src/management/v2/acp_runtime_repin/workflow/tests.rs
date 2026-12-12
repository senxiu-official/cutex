use super::*;

const AT: i64 = 1_800_000_000;

fn pin(release: &str) -> Pin {
    serde_json::from_value(serde_json::json!({
        "node": "/fixture/node", "adapter": format!("/fixture/{release}/src/server.mjs"),
        "cli": "/fixture/agy", "install_root": "/fixture", "version": release, "rg": null,
    }))
    .unwrap()
}

fn pending() -> Pending {
    serde_json::from_value(serde_json::json!({
        "sessionId": "cutex.fixture", "requestId": "fixture-repin", "previous": "antigravity-r1",
        "target": "antigravity-r3", "requestedAt": chrono::DateTime::from_timestamp(AT, 0).unwrap().to_rfc3339(),
        "oldPin": pin("antigravity-r1"), "targetPin": pin("antigravity-r3"), "futureField": "ignored",
    })).unwrap()
}

struct Fixture {
    current: Pin,
    generation: u64,
    online: bool,
    stale_binding: bool,
    queued: usize,
    drained: usize,
    probe_unavailable: bool,
    target_missing: bool,
    prior_missing: bool,
    start_fault: Option<Fault>,
    rollback_fault: Option<Fault>,
    starts: usize,
    stops: usize,
    intent: bool,
    persisted: Option<Vec<u8>>,
}

impl Fixture {
    fn new(online: bool) -> Self {
        Self {
            current: pin("antigravity-r1"),
            generation: 42,
            online,
            stale_binding: false,
            queued: 0,
            drained: 0,
            probe_unavailable: false,
            target_missing: false,
            prior_missing: false,
            start_fault: None,
            rollback_fault: None,
            starts: 0,
            stops: 0,
            intent: online,
            persisted: None,
        }
    }
}

impl Runtime for Fixture {
    fn occurrence(&mut self) -> Result<Occurrence, Fault> {
        Ok(Occurrence {
            pin: self.current.clone(),
            generation: self.generation,
            bound: self.online || self.stale_binding,
            live: self.online,
            intended_online: self.intent,
        })
    }
    fn idle(&mut self) -> Idle {
        if self.probe_unavailable {
            Idle::Unavailable
        } else if self.queued > 0 {
            Idle::Busy
        } else {
            Idle::Yes
        }
    }
    fn verify(&mut self, pin_arg: &Pin, _check_selected: bool) -> Result<(), Fault> {
        if (self.target_missing && pin_arg == &pin("antigravity-r3"))
            || (self.prior_missing && pin_arg == &pin("antigravity-r1"))
        {
            return Err(Fault::new(
                "acp_repin_binding_unavailable",
                "missing component",
            ));
        }
        Ok(())
    }
    fn checkpoint(&mut self, pending: &Pending) -> Result<(), Fault> {
        self.persisted = Some(serde_json::to_vec(pending).unwrap());
        Ok(())
    }
    fn stop(&mut self, _: &Occurrence) -> Result<(), Fault> {
        assert!(self.online || self.stale_binding);
        if self.online {
            let saved: Pending = serde_json::from_slice(self.persisted.as_ref().unwrap()).unwrap();
            assert_eq!(saved.restart_generation, Some(self.generation));
        }
        assert_eq!(self.queued, 0);
        self.stops += 1;
        self.online = false;
        self.stale_binding = false;
        self.intent = false;
        Ok(())
    }
    fn commit(&mut self, _: &Occurrence, target: &Pin) -> Result<(), Fault> {
        assert!(!self.online);
        self.current = target.clone();
        Ok(())
    }
    fn start(&mut self, suffix: &str) -> Result<(), Fault> {
        if suffix == "rollback-online" {
            assert!(self.intent, "offline intent survived rollback");
            if let Some(fault) = self.rollback_fault.take() {
                return Err(fault);
            }
        } else if let Some(fault) = self.start_fault.take() {
            return Err(fault);
        }
        if !self.online {
            self.starts += 1;
            self.generation += 1;
            self.online = true;
            self.intent = true;
        }
        Ok(())
    }
    fn restore_online_intent(&mut self) -> Result<(), Fault> {
        self.intent = true;
        Ok(())
    }
}

#[test]
fn stale_binding_does_not_restart_a_session_with_offline_intent() {
    let mut runtime = Fixture::new(false);
    runtime.stale_binding = true;
    let mut request = pending();
    assert!(matches!(
        advance(&mut runtime, &mut request, AT),
        Progress::Done
    ));
    assert_eq!(runtime.current, pin("antigravity-r3"));
    assert_eq!((runtime.stops, runtime.starts), (1, 0));
    assert!(!runtime.online && !runtime.intent);
}

#[test]
fn missing_prior_pin_leaves_intent_offline_on_rollback() {
    let mut runtime = Fixture::new(true);
    runtime.prior_missing = true;
    runtime.start_fault = Some(Fault::new("runtime_start_failed", "fixture failed"));
    let Progress::Failed(error) = advance(&mut runtime, &mut pending(), AT) else {
        panic!("missing previous pin did not fail the rollback")
    };
    assert_eq!(
        error.rollback_code.as_deref(),
        Some("acp_repin_binding_unavailable")
    );
    assert_eq!(runtime.current, pin("antigravity-r3"));
    assert!(!runtime.intent && !runtime.online);
}

#[test]
fn resumed_restart_and_rollback_each_get_a_retry_after_an_outage() {
    for rollback in [false, true] {
        let mut runtime = Fixture::new(false);
        let mut request = pending();
        start_window(&mut request, &runtime.occurrence().unwrap(), AT);
        runtime.current = pin("antigravity-r3");
        let transient = Some(Fault::retry("launch_claim_host_busy", "fixture conflict"));
        if rollback {
            runtime.rollback_fault = transient;
            request.rollback = Some(Fault::new("runtime_start_failed", "saved failure"));
            request.rollback_at = Some(AT);
        } else {
            runtime.start_fault = transient;
        }
        let resumed_at = AT + 1000;
        assert!(matches!(
            advance(&mut runtime, &mut request, resumed_at),
            Progress::Waiting
        ));
        assert_eq!(request.retry_at, Some(resumed_at + 5));
        assert_eq!(request.rollback_expired_retry, rollback);
        assert_eq!(request.restart_expired_retry, !rollback);
        let result = advance(&mut runtime, &mut request, resumed_at + 5);
        if rollback {
            assert!(
                matches!(result, Progress::Failed(error) if error.code == "acp_repin_failed_rolled_back")
            );
        } else {
            assert!(matches!(result, Progress::Done));
        }
        assert!(runtime.online && runtime.intent);
    }
}

#[test]
fn offline_applies_immediately_without_a_restart() {
    let mut runtime = Fixture::new(false);
    assert!(matches!(
        advance(&mut runtime, &mut pending(), AT),
        Progress::Done
    ));
    assert_eq!(runtime.current, pin("antigravity-r3"));
    assert_eq!((runtime.stops, runtime.starts), (0, 0));
}

#[test]
fn finisher_waits_for_the_delivery_gap_then_drains_once_and_restarts_once() {
    let mut runtime = Fixture::new(true);
    let mut request = pending();
    runtime.queued = 1;
    assert!(matches!(
        advance(&mut runtime, &mut request, AT),
        Progress::Waiting
    ));
    assert!(request.restart_generation.is_none());
    assert_eq!(runtime.stops, 0);
    runtime.drained += std::mem::take(&mut runtime.queued);
    assert!(matches!(
        advance(&mut runtime, &mut request, AT + 2),
        Progress::Done
    ));
    assert_eq!((runtime.drained, runtime.stops, runtime.starts), (1, 1, 1));
}

#[test]
fn daemon_can_resume_after_stop_commit_or_online_without_a_second_restart() {
    for crash_after_commit in [false, true] {
        let mut runtime = Fixture::new(true);
        let mut request = pending();
        let current = runtime.occurrence().unwrap();
        start_window(&mut request, &current, AT);
        runtime.checkpoint(&request).unwrap();
        runtime.stop(&current).unwrap();
        if crash_after_commit {
            let current = runtime.occurrence().unwrap();
            runtime
                .commit(&current, request.new_pin().unwrap())
                .unwrap();
        }
        let mut restored = serde_json::from_slice(runtime.persisted.as_ref().unwrap()).unwrap();
        assert!(matches!(
            advance(&mut runtime, &mut restored, AT + 5),
            Progress::Done
        ));
        // Crash again before the persisted request is cleared.
        assert!(matches!(
            advance(&mut runtime, &mut restored, AT + 10),
            Progress::Done
        ));
        assert_eq!(runtime.current, pin("antigravity-r3"));
        assert_eq!((runtime.stops, runtime.starts), (1, 1));
    }
}

#[test]
fn daemon_recovery_honors_online_intent_after_dead_binding_was_reconciled() {
    let mut runtime = Fixture::new(false);
    runtime.intent = true;
    let mut request = pending();
    assert!(matches!(
        advance(&mut runtime, &mut request, AT),
        Progress::Done
    ));
    assert_eq!(runtime.stops, 0);
    assert_eq!(runtime.starts, 1);
    assert_eq!(runtime.current, pin("antigravity-r3"));
    assert!(runtime.online);
}

#[test]
fn missing_target_does_not_stop_a_healthy_runtime() {
    let mut runtime = Fixture::new(true);
    runtime.target_missing = true;
    let Progress::Failed(error) = advance(&mut runtime, &mut pending(), AT) else {
        panic!("missing target accepted")
    };
    assert_eq!(error.code, "acp_repin_binding_unavailable");
    assert_eq!((runtime.stops, runtime.starts), (0, 0));
    assert!(runtime.online);
}

#[test]
fn failed_restart_restores_the_previous_pin_and_preserves_its_cause() {
    let mut runtime = Fixture::new(true);
    runtime.start_fault = Some(Fault::new("runtime_start_failed", "fixture failed"));
    let Progress::Failed(error) = advance(&mut runtime, &mut pending(), AT) else {
        panic!("failure was hidden")
    };
    assert_eq!(error.code, "acp_repin_failed_rolled_back");
    assert_eq!(error.cause_code.as_deref(), Some("runtime_start_failed"));
    assert_eq!(runtime.current, pin("antigravity-r1"));
    assert!(runtime.online && runtime.intent);
    assert_eq!((runtime.stops, runtime.starts), (1, 1));
}

#[test]
fn failed_rollback_exposes_both_codes_and_keeps_the_old_pin_recoverable() {
    let mut runtime = Fixture::new(true);
    runtime.start_fault = Some(Fault::new("runtime_start_failed", "fixture failed"));
    runtime.rollback_fault = Some(Fault::new("runtime_unreachable", "fixture unreachable"));
    let Progress::Failed(error) = advance(&mut runtime, &mut pending(), AT) else {
        panic!("failure was hidden")
    };
    assert_eq!(error.code, "acp_repin_rollback_failed");
    assert_eq!(error.rollback_code.as_deref(), Some("runtime_unreachable"));
    assert_eq!(runtime.current, pin("antigravity-r1"));
    assert!(runtime.intent);
}

#[test]
fn retries_conflicts_without_repeating_stop_and_honors_repeat_requests() {
    let mut runtime = Fixture::new(true);
    let mut request = pending();
    runtime.start_fault = Some(Fault::retry("launch_claim_host_busy", "fixture conflict"));
    assert!(matches!(
        advance(&mut runtime, &mut request, AT),
        Progress::Waiting
    ));
    assert!(request.rollback.is_none());
    assert!(matches!(
        advance(&mut runtime, &mut request, AT + 5),
        Progress::Done
    ));
    assert!(matches!(
        advance(&mut runtime, &mut request, AT + 6),
        Progress::Done
    ));
    assert_eq!((runtime.stops, runtime.starts), (1, 1));
}

#[test]
fn unavailable_idle_probe_stops_retrying_after_a_deadline() {
    let mut runtime = Fixture::new(true);
    let mut request = pending();
    runtime.probe_unavailable = true;
    assert!(matches!(
        advance(&mut runtime, &mut request, AT),
        Progress::Waiting
    ));
    assert_eq!(request.retry_at, Some(AT + 5));
    let Progress::Failed(error) = advance(&mut runtime, &mut request, AT + 45) else {
        panic!("unbounded retry")
    };
    assert_eq!(error.code, "acp_repin_idle_unavailable");
    assert_eq!((runtime.stops, runtime.starts), (0, 0));
}

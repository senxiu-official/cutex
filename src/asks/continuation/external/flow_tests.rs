//! Real AskStore fences and fake runtime. No host process is started.
use super::*;
use crate::asks::{
    continuation::external::{probe::Operation, FileMode, Outcome, Registration},
    store::AskStore,
};
use crate::config::ExternalCommandLimits;

fn command() -> WakeCondition {
    WakeCondition::Command {
        argv: vec![
            std::env::temp_dir()
                .join("private-never-run")
                .to_string_lossy()
                .into_owned(),
            "private-argv".into(),
        ],
        timeout_seconds: 3600,
    }
}

fn declare(f: &Fixture, wake: WakeCondition, now: DateTime<Utc>) -> (DeclareRequest, Value) {
    declare_round(f, 1, wake, now)
}

fn persisted_wake_due(f: &Fixture) -> DateTime<Utc> {
    f.store.inspect(|state| {
        state.asks[&f.ask].bounded_continuation.current.as_ref().unwrap()
            .next_wake_at.expect("a completed external operation has a wake time")
    }).unwrap()
}

fn declare_round(
    f: &Fixture,
    n: u32,
    wake: WakeCondition,
    now: DateTime<Utc>,
) -> (DeclareRequest, Value) {
    let mut request = f.request(n);
    request.wake = Some(wake);
    let response = f
        .store
        .with_records(&[&f.ask], |state| {
            let context = attempt_identity(&state.asks[&f.ask], n).unwrap();
            let mut ready = Registration::synthetic(
                context,
                request.wake.as_ref().unwrap(),
                now,
                Default::default(),
            );
            declare_registered(
                state,
                TARGET,
                &f.ask,
                &request,
                guards(),
                now,
                None,
                Some(&mut ready),
            )
            .unwrap()
        })
        .unwrap();
    (request, response)
}

fn guards() -> Guards {
    Guards {
        online: true,
        permission_valid: true,
        occurrence_valid: true,
        ..Default::default()
    }
}

fn conditions() -> [(&'static str, WakeCondition); 4] {
    [
        (
            "file",
            WakeCondition::File {
                path: "private-path".into(),
                mode: FileMode::Changed,
                timeout_seconds: 3600,
            },
        ),
        (
            "processExit",
            WakeCondition::ProcessExit {
                pid: 321908337,
                started_at: "817263544".into(),
                timeout_seconds: 3600,
            },
        ),
        (
            "http",
            WakeCondition::Http {
                url: "http://127.0.0.1/private-url".into(),
                timeout_seconds: 3600,
            },
        ),
        ("command", command()),
    ]
}

#[path = "compat_tests.rs"]
mod compat;

#[test]
fn external_waits_have_real_deadlines_redacted_facts_and_no_idle_budget_cost() {
    if crate::asks::store::tests::run_with_private_hot_cache() {
        return;
    }
    for (kind, wake) in conditions() {
        let f = Fixture::new("host-waits");
        let (req, value) = declare(&f, wake, f.now);
        assert_eq!(value["continuation"]["waitKind"], kind);
        assert_eq!(
            value["continuation"]["deadlineAt"],
            json!(f.now + Duration::hours(1))
        );
        let op = Operation::at(&f.store, &f.ask);
        assert_eq!(
            op.claim(&f.store),
            None,
            "a running turn cannot start host IO"
        );
        f.finish(1, f.now, "completed");
        let reopened = AskStore::at(f.store.dir());
        let mut state = reopened.snapshot().unwrap();
        assert_eq!(
            declare_current(&mut state, TARGET, &f.ask, &req, guards(), f.now, None).unwrap()
                ["replayed"],
            true
        );
        let a = &state.asks[&f.ask];
        let public = crate::asks::view::owner_view(&state, a);
        let summary = crate::asks::view::continuation_wait(a);
        assert_eq!(summary["deadlineAt"], value["continuation"]["deadlineAt"]);
        assert_eq!(summary["kind"], kind);
        let wire = json!([value, public, summary, projection(&a.bounded_continuation)]).to_string();
        for private in [
            "private-baseline",
            "private-path",
            "private-argv",
            "private-url",
            "817263544",
            "321908337",
        ] {
            assert!(!wire.contains(private), "published {private}");
        }
        let mut data = a.bounded_continuation.clone();
        for n in 1..=12 {
            assert_eq!(
                data.evaluate(guards(), f.now + Duration::minutes(n), None),
                Eligibility::Waiting
            );
        }
        assert_eq!(data.current.as_ref().unwrap().empty_wakes, 0);
        assert_eq!(data, a.bounded_continuation);
        let outcome = match kind {
            "command" => Outcome::Command {
                exit_code: Some(7),
                tail: format!("{}private-tail", "界".repeat(4096)),
            },
            "http" => Outcome::Http { status: 503 },
            _ => Outcome::Satisfied,
        };
        assert!(op.finish(&reopened, outcome));
        assert!(!op.finish(&reopened, Outcome::Timeout));
        // The worker records completion with wall time. Advance the fake
        // scheduler only to a tick on or after that persisted completion.
        let first_tick = persisted_wake_due(&f).max(f.now + Duration::seconds(10));
        f.tick_at(first_tick);
        f.tick_at(first_tick + Duration::seconds(1));
        let turns = f.runtime.submitted.borrow();
        assert_eq!(turns.len(), 2, "{kind} did not resume");
        let message = &turns[1].1.text;
        assert!(message.contains(&format!("[{kind} wake for the handler]")));
        if kind == "command" {
            assert!(
                message.contains("exit code 7")
                    && message.contains("untrusted")
                    && message.contains("private-tail")
            );
            assert!(message.matches('界').count() * 3 < 8192);
            let s = f.store.snapshot().unwrap();
            let a = &s.asks[&f.ask];
            assert!(!crate::asks::view::owner_view(&s, a)
                .to_string()
                .contains("private-tail"));
            assert!(!json!(s.notices).to_string().contains("private-tail"));
        }
        if kind == "http" {
            assert!(message.contains("503"))
        }
    }
}

#[test]
fn expired_condition_wakes_once_with_reason_without_a_host_probe() {
    let f = Fixture::new("deadline");
    let wake = WakeCondition::File {
        path: "private-path".into(),
        mode: FileMode::Exists,
        timeout_seconds: 1,
    };
    declare(&f, wake, f.now - Duration::seconds(5));
    f.finish(1, f.now, "completed");
    for tick in 1..=100 {
        // Admission can be deferred while a concurrent authority probe
        // holds the fence. Reconcile again as the daemon does.
        f.tick(tick);
        if f.store
            .inspect(|s| {
                s.asks[&f.ask]
                    .bounded_continuation
                    .current
                    .as_ref()
                    .unwrap()
                    .next_wake_at
                    .is_some()
            })
            .unwrap()
        {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    f.tick(101);
    f.tick(102);
    let sent = f.runtime.submitted.borrow();
    assert_eq!(sent.len(), 2);
    assert!(sent[1].1.text.contains("timeout"));
}

#[test]
fn command_recovery_is_receipt_only_and_stale_completion_cannot_win() {
    if crate::asks::store::tests::run_with_private_hot_cache() {
        return;
    }
    let f = Fixture::new("restart-host-wait");
    let (old, _) = declare(&f, command(), f.now);
    let stale = Operation::at(&f.store, &f.ask);
    let mut updated = old.clone();
    updated.expected_revision = Some(1);
    updated.action_id = "replace".into();
    f.store
        .with_state(|s| {
            let mut prepared = Registration::synthetic(
                attempt_identity(&s.asks[&f.ask], 1).unwrap(),
                updated.wake.as_ref().unwrap(),
                f.now,
                Default::default(),
            );
            declare_registered(
                s,
                TARGET,
                &f.ask,
                &updated,
                guards(),
                f.now,
                None,
                Some(&mut prepared),
            )
            .unwrap()
        })
        .unwrap();
    f.finish(1, f.now, "completed");
    assert!(!stale.finish(&f.store, Outcome::Satisfied));
    let op = Operation::at(&f.store, &f.ask);
    assert_eq!(op.claim(&f.store), Some(false));
    for _ in 0..3 {
        let store = AskStore::at(f.store.dir());
        assert_eq!(op.claim(&store), Some(true));
    }
    assert!(op.finish(&f.store, Outcome::Interrupted));
    f.tick(10);
    f.tick(11);
    let turns = f.runtime.submitted.borrow();
    assert_eq!(turns.len(), 2);
    assert!(turns[1].1.text.contains("interrupted"));
}

#[test]
fn stopped_condition_rejects_late_completion_and_does_not_wake() {
    let f = Fixture::new("stop-host-wait");
    declare(&f, command(), f.now);
    f.finish(1, f.now, "completed");
    let op = Operation::at(&f.store, &f.ask);
    crate::asks::tools::close_ask(&f.store, None, &f.ask, "stop", f.now).unwrap();
    assert!(!op.finish(&f.store, Outcome::Satisfied));
    assert_eq!(op.claim(&f.store), None);
    f.tick(3601);
    assert_eq!(f.runtime.submitted.borrow().len(), 1);
}

#[test]
fn concurrent_local_and_inbound_declarations_share_the_last_host_or_handler_slot() {
    use crate::asks::model::Requester;
    for same_handler in [true, false] {
        let f = Fixture::new("command-race");
        let other = crate::asks::new_id("ask");
        let peer_target = if same_handler {
            TARGET
        } else {
            "cutex.00000000-0000-0000-0000-0000000000c1"
        };
        f.store
            .with_state(|s| {
                let mut a = (*s.asks[&f.ask]).clone();
                a.ask_id = other.clone();
                a.target_cutex_session_id = peer_target.into();
                a.requester = Requester::Peer {
                    peer_id: "ci-test".into(),
                    name: None,
                    label: "other host".into(),
                    cutex_session_id: "remote".into(),
                };
                s.asks.insert(other.clone(), a.into());
            })
            .unwrap();
        let limits = ExternalCommandLimits {
            per_agent: if same_handler { 1 } else { 2 },
            per_host: if same_handler { 2 } else { 1 },
            timeout_seconds: 3600,
        };
        let barrier = std::sync::Barrier::new(2);
        // Exercise the quota reservation itself, independently of the
        // per-session runtime lease that normally serializes declarations.
        let store = &f.store;
        let now = f.now;
        let id = &f.ask;
        let compete = |id: &str| {
            let store = AskStore::at(store.dir());
            let attempt = attempt_identity(&store.snapshot().unwrap().asks[id], 1).unwrap();
            let actor = Actor::Agent {
                session_id: attempt.owner_session_id.clone(),
            };
            let wake = command();
            let mut ready = Registration::synthetic(attempt.clone(), &wake, now, limits);
            let req = DeclareRequest {
                action_id: format!("command-{id}"),
                expected_attempt_id: attempt.attempt_id.clone(),
                expected_revision: None,
                note: "wait".into(),
                wake: Some(wake),
            };
            barrier.wait();
            store
                .with_records(&[id], |state| {
                    let plan = ready
                        .validate(state, &attempt, req.wake.as_ref(), now)
                        .map_err(|e| e.code)?;
                    state.update_ask(id, now, |a| {
                        let data = &mut a.bounded_continuation;
                        data.declare_authenticated(
                            &actor,
                            &attempt,
                            &req,
                            false,
                            Guards {
                                running_turn: true,
                                ..guards()
                            },
                            Default::default(),
                            now,
                        )
                        .unwrap();
                        data.current.as_mut().unwrap().external = plan;
                    });
                    Ok::<_, &'static str>(())
                })
                .unwrap()
        };
        let pair = std::thread::scope(|s| {
            let x = s.spawn(|| compete(id));
            let y = s.spawn(|| compete(&other));
            [x.join().unwrap(), y.join().unwrap()]
        });
        assert_eq!(pair.iter().filter(|x| x.is_ok()).count(), 1);
        assert!(pair.contains(&Err(if same_handler {
            "command_agent_limit"
        } else {
            "command_host_limit"
        })));
    }
}

#[test]
fn stop_and_signal_racing_on_reopened_store_never_start_another_turn() {
    for finish_first in [false, true] {
        let f = Fixture::new("stop-vs-host-event");
        declare(&f, command(), f.now);
        f.finish(1, f.now, "completed");
        let op = Operation::at(&f.store, &f.ask);
        if finish_first {
            assert!(op.finish(&f.store, Outcome::Satisfied));
        }
        let barrier = std::sync::Barrier::new(2);
        let id = &f.ask;
        let now = f.now;
        let store = &f.store;
        let selection = crate::config::instance::selected().unwrap();
        std::thread::scope(|s| {
            let event = s.spawn(|| {
                crate::config::instance::set_test_selection(selection.clone());
                let db = AskStore::at(store.dir());
                barrier.wait();
                let accepted = op.finish(&db, Outcome::Http { status: 418 });
                if finish_first {
                    assert!(!accepted)
                }
            });
            let stop = s.spawn(|| {
                crate::config::instance::set_test_selection(selection.clone());
                let db = AskStore::at(store.dir());
                barrier.wait();
                crate::asks::tools::close_ask(&db, None, id, "stop", now).unwrap();
            });
            event.join().unwrap();
            stop.join().unwrap();
        });
        assert!(!op.finish(store, Outcome::Timeout));
        f.tick(3601);
        assert_eq!(f.runtime.submitted.borrow().len(), 1);
        assert!(!store.snapshot().unwrap().asks[id].resume_pending());
    }
}

#[test]
fn external_condition_shape_is_strict_and_preflight_cannot_commit_a_draft() {
    let f = Fixture::new("host-shape");
    let mut req = f.request(1);
    for bad in [
        json!({"kind":"http","url":"http://127.0.0.1/"}),
        json!({"kind":"file","mode":"exists","path":"private","timeoutSeconds":1,"headers":{}}),
        json!({"kind":"processExit","pid":12,"startedAt":134,"timeoutSeconds":1}),
        json!({"kind":"command","argv":["x"],"timeoutSeconds":10,"env":{"SECRET":"never"}}),
    ] {
        assert!(serde_json::from_value::<WakeCondition>(bad).is_err());
    }
    for timeout_seconds in [0, 86401] {
        req.wake = Some(WakeCondition::Http {
            url: "http://127.0.0.1/".into(),
            timeout_seconds,
        });
        assert!(req.argument_issue().unwrap().contains("timeoutSeconds"));
    }
    req.wake = Some(command());
    let before = f.store.snapshot().unwrap();
    let mut registration = Registration::default();
    let check = f
        .store
        .with_records(&[&f.ask], |state| {
            declare_registered(
                state,
                TARGET,
                &f.ask,
                &req,
                guards(),
                f.now,
                None,
                Some(&mut registration),
            )
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(check.code, "condition_preflight");
    assert_eq!(
        before.asks[&f.ask],
        f.store.snapshot().unwrap().asks[&f.ask]
    );
    let (req, ok) = declare(&f, command(), f.now);
    let receipt = crate::asks::continuation::external::coordinate(|probe| {
        f.store
            .with_records(&[&f.ask], |state| {
                declare_registered(
                    state,
                    TARGET,
                    &f.ask,
                    &req,
                    guards(),
                    f.now,
                    None,
                    Some(probe),
                )
            })
            .unwrap()
    })
    .unwrap();
    assert_eq!(receipt["replayed"], true);
    assert_eq!(receipt["continuation"], ok["continuation"]);
}

#[test]
fn cancellation_signals_are_idempotent_and_wake_blocked_waiters() {
    use crate::asks::continuation::external::Cancel;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let cancel = Cancel::new();
    let count = Arc::new(AtomicUsize::new(0));
    let register = || {
        let count = count.clone();
        cancel.on_cancel(move || {
            count.fetch_add(1, Ordering::Relaxed);
        });
    };
    register();
    std::thread::scope(|s| {
        let waiter = s.spawn(|| cancel.wait(std::time::Duration::from_secs(20)));
        cancel.cancel();
        cancel.cancel();
        register();
        assert!(waiter.join().unwrap());
    });
    assert_eq!(count.load(Ordering::Relaxed), 2);
}

#[test]
fn idle_external_monitor_drafts_no_store_and_is_cancelled_after_stop() {
    let f = Fixture::new("host-idle");
    declare(
        &f,
        WakeCondition::File {
            path: "private-path".into(),
            mode: FileMode::Changed,
            timeout_seconds: 120,
        },
        f.now,
    );
    f.finish(1, f.now, "completed");
    let op = Operation::at(&f.store, &f.ask);
    op.with_waiting_monitor(|cancel| {
        let before = f.store.shared().unwrap();
        let copies = crate::asks::store::whole_state_copies_on_this_thread();
        for seconds in 1..=16 {
            tick_due(
                &f.world,
                &f.runtime,
                &f.store,
                f.now + Duration::seconds(seconds),
            )
            .unwrap();
        }
        assert_eq!(
            crate::asks::store::whole_state_copies_on_this_thread(),
            copies
        );
        assert_eq!(f.store.shared().unwrap().revision, before.revision);
        assert!(!cancel.is_cancelled());
        crate::asks::tools::close_ask(&f.store, None, &f.ask, "stop", f.now).unwrap();
        tick_due(
            &f.world,
            &f.runtime,
            &f.store,
            f.now + Duration::seconds(17),
        )
        .unwrap();
        assert!(cancel.is_cancelled());
    });
    assert_eq!(f.runtime.submitted.borrow().len(), 1);
}

// A real file baseline and a real adapter thread under a private handler
// identity. The only runtime is FakeRuntime. Replace the file between
// registration and yield, then check restart and permission revocation.
#[cfg(any(target_os = "linux", windows))]
#[test]
fn private_file_preflight_to_runtime_rechecks_change_and_generation() {
    use crate::session::{
        model::CutexSessionRecord,
        store::{cutex_sessions_path, load_cutex_session_store, save_cutex_session_store},
    };
    use std::fs;
    for revoke in [false, true] {
        let f = Fixture::new("host-boundary");
        assert!(cutex_sessions_path()
            .unwrap()
            .starts_with(f.store.dir().join("instance")));
        let root = f.dirs[0].join("workspace");
        fs::create_dir_all(&root).unwrap();
        let path = root.join("private-target");
        fs::write(&path, b"old").unwrap();
        let identity = attempt_identity(&f.store.snapshot().unwrap().asks[&f.ask], 1).unwrap();
        let mut session = CutexSessionRecord::new(
            TARGET.into(),
            None,
            crate::platform::host::current_host_name(),
            root.to_string_lossy().into_owned(),
            None,
        )
        .unwrap();
        session.agent_enabled = true;
        session.sandbox_mode = Some("danger-full-access".into());
        session.approval_policy = Some("never".into());
        session.runtime_generation = identity.runtime_generation;
        let save = |session: &CutexSessionRecord| {
            let mut sessions = load_cutex_session_store().unwrap();
            sessions.sessions.insert(TARGET.into(), session.clone());
            save_cutex_session_store(&sessions).unwrap();
        };
        save(&session);
        let mut request = f.request(1);
        request.wake = Some(WakeCondition::File {
            path: "private-target".into(),
            mode: FileMode::Changed,
            timeout_seconds: 300,
        });
        let mut passes = 0;
        let mut run = |probe: &mut Registration| {
            passes += 1;
            f.store
                .with_records(&[&f.ask], |s| {
                    declare_registered(
                        s,
                        TARGET,
                        &f.ask,
                        &request,
                        guards(),
                        f.now,
                        None,
                        Some(probe),
                    )
                })
                .unwrap()
        };
        let accepted = crate::asks::continuation::external::coordinate(&mut run).unwrap();
        assert_eq!(passes, 2);
        assert!(!accepted.to_string().contains("private-target"));
        fs::write(path, b"changed before yielding").unwrap();
        if revoke {
            session.runtime_generation += 1;
            save(&session);
        }
        f.finish(1, f.now, "completed");
        let reopened = AskStore::at(f.store.dir());
        for _ in 0..120 {
            scheduler::tick(&f.world, &f.runtime, &reopened, Utc::now()).unwrap();
            if f.runtime.submitted.borrow().len() > 1 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let calls = f.runtime.submitted.borrow();
        assert_eq!(calls.len(), 2);
        let text = &calls[1].1.text;
        assert!(!text.contains("private-target"));
        assert!(text.contains(if revoke {
            "watchPermissionDenied"
        } else {
            "condition satisfied"
        }));
    }
}

#[test]
fn late_store_commit_preserves_only_a_timely_command_receipt() {
    for receipt in [true, false] {
        let f = Fixture::new("receipt-deadline");
        declare(&f, command(), f.now);
        f.finish(1, f.now, "completed");
        let op = Operation::at(&f.store, &f.ask);
        assert_eq!(op.claim(&f.store), Some(false));
        // Advance the simulated deadline after the adapter has returned,
        // without making this test sleep or race the system clock.
        f.store
            .with_records(&[&f.ask], |state| {
                state.update_ask(&f.ask, f.now, |a| {
                    let record = a.bounded_continuation.current.as_mut().unwrap();
                    record.deadline_at = f.now - Duration::seconds(1);
                    record.external.as_mut().unwrap().context.deadline_at = record.deadline_at;
                });
            })
            .unwrap();
        let outcome = if receipt {
            Outcome::Command {
                exit_code: Some(7),
                tail: String::new(),
            }
        } else {
            Outcome::Cancelled
        };
        assert!(op.finish(&f.store, outcome));
        f.tick(61);
        f.tick(62);
        let turns = f.runtime.submitted.borrow();
        assert_eq!(turns.len(), 2);
        assert!(turns[1]
            .1
            .text
            .contains(if receipt { "exit code 7" } else { "timeout" }));
    }
}

// Measure only the scheduler's idle path. Synthetic occupied monitor slots
// keep this separate from the OS-specific blocking and cancellation tests.
#[test]
#[ignore = "EVA-sized, marked private runner scale probe"]
fn waste_scale_external_conditions_idle() {
    fn occupied(ops: &[Operation], work: &mut dyn FnMut()) {
        if let Some((first, remaining)) = ops.split_first() {
            first.with_waiting_monitor(|signal| {
                occupied(remaining, work);
                assert!(!signal.is_cancelled());
            });
        } else {
            work()
        }
    }
    fn thread_cpu_ns() -> Option<u64> {
        #[cfg(target_os = "linux")]
        return std::fs::read_to_string("/proc/thread-self/schedstat")
            .ok()?
            .split_whitespace()
            .next()?
            .parse()
            .ok();
        #[cfg(not(target_os = "linux"))]
        None
    }
    let f = Fixture::new("scale-host-idle");
    declare(
        &f,
        WakeCondition::File {
            path: "private-path".into(),
            mode: FileMode::Changed,
            timeout_seconds: 3600,
        },
        f.now,
    );
    f.finish(1, f.now, "completed");
    let filler = crate::test_support::waste_scale::asks();
    let mut ids = vec![f.ask.clone()];
    f.store
        .with_state(|s| {
            s.asks.extend(filler.asks);
            let original = (*s.asks[&f.ask]).clone();
            for _ in 1..16 {
                let mut copy = original.clone();
                let id = crate::asks::new_id("ask");
                copy.ask_id = id.clone();
                let record = copy.bounded_continuation.current.as_mut().unwrap();
                record.declaration.source.delegation_id = id.clone();
                record.declaration.source.attempt_id = format!("{id}#1");
                let plan = record.external.as_mut().unwrap();
                plan.context.attempt = record.declaration.source.clone();
                plan.context.operation_id = crate::asks::new_id("wake");
                s.asks.insert(id.clone(), copy.into());
                ids.push(id);
            }
        })
        .unwrap();
    let ops = ids
        .iter()
        .map(|id| Operation::at(&f.store, id))
        .collect::<Vec<_>>();
    occupied(&ops, &mut || {
        let before = f.store.shared().unwrap();
        let copies = crate::asks::store::whole_state_copies_on_this_thread();
        let mut samples = Vec::with_capacity(100);
        let cpu = thread_cpu_ns();
        for n in 1..=100 {
            let start = std::time::Instant::now();
            tick_due(&f.world, &f.runtime, &f.store, f.now + Duration::seconds(n)).unwrap();
            samples.push(start.elapsed());
        }
        let used = cpu.and_then(|start| thread_cpu_ns()?.checked_sub(start));
        assert_eq!(f.store.shared().unwrap().revision, before.revision);
        assert_eq!(
            crate::asks::store::whole_state_copies_on_this_thread(),
            copies
        );
        crate::test_support::waste_scale::emit(
            "external_conditions_idle",
            &samples,
            0,
            json!({"asks": before.asks.len(), "conditions": ops.len(), "thread_cpu_ns": used}),
        );
    });
}

#[test]
fn eight_one_second_timeouts_back_off_then_pause_across_redeclarations() {
    let f = Fixture::new("external-empty-stall");
    let mut seconds = 0;
    for n in 1..=9 {
        let at = f.now + Duration::seconds(seconds);
        declare_round(
            &f,
            n,
            WakeCondition::File {
                path: "synthetic".into(),
                mode: FileMode::Exists,
                timeout_seconds: 1,
            },
            at,
        );
        f.finish(n, at, "completed");
        let reopened = AskStore::at(f.store.dir());
        let snapshot = reopened.snapshot().unwrap();
        let ask = &snapshot.asks[&f.ask];
        let r = ask.bounded_continuation.current.as_ref().unwrap();
        assert_eq!(r.empty_wakes, n - 1);
        if n == 9 {
            assert_eq!(r.state, Phase::Paused);
            assert_eq!(r.limit_reason, Some(LimitReason::Stall));
            assert!(ask.is_open());
            assert!(ask.bounded_continuation.stall_delivery_id.is_some());
            assert_eq!(f.runtime.submitted.borrow().len(), 9);
            return;
        }
        let op = Operation::at(&reopened, &f.ask);
        assert!(op.finish(&reopened, Outcome::Timeout));
        let s = reopened.snapshot().unwrap();
        let due = s.asks[&f.ask]
            .bounded_continuation
            .current
            .as_ref()
            .unwrap()
            .next_wake_at
            .unwrap();
        if n > 1 {
            let delay = [120, 240, 480, 900, 900, 900, 900][(n - 2) as usize];
            assert!(due >= at + Duration::seconds(delay));
            f.tick(seconds + delay - 1);
            assert_eq!(f.runtime.submitted.borrow().len(), n as usize);
        }
        seconds = (due - f.now).num_seconds().max(seconds) + 1;
        f.tick(seconds);
        assert_eq!(f.runtime.submitted.borrow().len(), n as usize + 1);
    }
}

#[test]
fn success_credit_belongs_to_the_completed_wake_and_does_not_skip_the_spacing_floor() {
    if crate::asks::store::tests::run_with_private_hot_cache() {
        return;
    }
    let f = Fixture::new("external-success-spacing");
    let wake = WakeCondition::File {
        path: "synthetic".into(),
        mode: FileMode::Changed,
        timeout_seconds: 3600,
    };
    declare(&f, wake.clone(), f.now);
    f.finish(1, f.now, "completed");
    let op = Operation::at(&f.store, &f.ask);
    assert!(op.finish_after(&f.store, Outcome::Satisfied, 60));
    let now = persisted_wake_due(&f).max(f.now + Duration::seconds(2));
    f.tick_at(now);
    declare_round(&f, 2, wake, now);
    f.finish(2, now, "completed");
    let reopened = AskStore::at(f.store.dir());
    let next = Operation::at(&reopened, &f.ask);
    assert!(next.finish(&reopened, Outcome::Satisfied));
    let snapshot = reopened.snapshot().unwrap();
    let data = &snapshot.asks[&f.ask].bounded_continuation;
    let r = data.current.as_ref().unwrap();
    assert_eq!(r.empty_wakes, 0);
    let due = r.next_wake_at.unwrap();
    assert!(due >= data.last_external_admission.unwrap() + Duration::seconds(60));
    f.tick_at(due - Duration::seconds(1));
    assert_eq!(f.runtime.submitted.borrow().len(), 2);
    let resumed_at = due + Duration::seconds(1);
    f.tick_at(resumed_at);
    f.declare(3);
    f.finish(3, resumed_at, "completed");
    let snapshot = reopened.snapshot().unwrap();
    assert_eq!(
        snapshot.asks[&f.ask]
            .bounded_continuation
            .current
            .as_ref()
            .unwrap()
            .empty_wakes,
        1
    );
}

#[test]
fn long_external_waits_have_eight_credits_then_back_off_and_stall() {
    let f = Fixture::new("external-credit-limit");
    let mut seconds = 0;
    for n in 1..=17 {
        let at = f.now + Duration::seconds(seconds);
        let wake = WakeCondition::File {
            path: "synthetic".into(),
            mode: FileMode::Changed,
            timeout_seconds: 3600,
        };
        declare_round(&f, n, wake, at);
        f.finish(n, at, "completed");
        let reopened = AskStore::at(f.store.dir());
        let state = reopened.snapshot().unwrap();
        let data = &state.asks[&f.ask].bounded_continuation;
        let r = data.current.as_ref().unwrap();
        assert_eq!(data.external_credits_used, (n - 1).min(8));
        assert_eq!(r.empty_wakes, n.saturating_sub(9));
        if n > 1 {
            assert_eq!(data.last_external_admission, Some(at));
        }
        if n == 17 {
            assert_eq!(r.state, Phase::Paused);
            assert_eq!(r.limit_reason, Some(LimitReason::Stall));
            return;
        }
        assert_eq!(r.state, Phase::Waiting);
        let op = Operation::at(&reopened, &f.ask);
        assert!(op.finish_after(&reopened, Outcome::Satisfied, 60));
        let snapshot = reopened.snapshot().unwrap();
        let due = snapshot.asks[&f.ask]
            .bounded_continuation
            .current
            .as_ref()
            .unwrap()
            .next_wake_at
            .unwrap();
        let delay = [60, 120, 240, 480, 900][r.empty_wakes.min(4) as usize];
        if n > 1 {
            assert!(due >= at + Duration::seconds(delay));
        }
        seconds += delay;
        f.tick(seconds);
        assert_eq!(f.runtime.submitted.borrow().len(), n as usize + 1);
    }
}

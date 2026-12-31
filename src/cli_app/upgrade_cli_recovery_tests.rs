use super::*;
use cutex::upgrade::manifest::MigrationClass;
use cutex::upgrade::state::{Run, RunKind};

fn interrupted(phase: Phase) -> Run {
    let mut run = Run::new(
        RunKind::Apply,
        "0.3.1",
        "0.3.2",
        Mode::Full,
        MigrationClass::RollbackSafe,
        60,
        PackageRun::None,
    );
    run.enter(phase, None);
    run
}

#[test]
fn unlocked_recovery_explains_live_reused_or_unverifiable_pid() {
    let mut run = interrupted(Phase::Starting);
    run.runner_pid = Some(42);
    for (live, reason) in [
        (Some(true), "may have been reused"),
        (None, "cannot verify runner PID 42"),
        (Some(false), "PID 42 has exited"),
    ] {
        let message = recovery_notice(&run, false, |_| live, &mut None, Instant::now())
            .unwrap_err()
            .to_string();
        assert!(message.contains(run.run_id.as_str()));
        assert!(message.contains(reason), "{message}");
        assert!(message.contains("tethys-une-core upgrade status --json"));
    }
}

#[test]
fn held_lock_reports_immediately_and_periodically_without_using_pid_as_authority() {
    let mut run = interrupted(Phase::WaitingReady);
    run.runner_pid = Some(42);
    let now = Instant::now();
    let mut last = None;
    for (seconds, expected) in [(0, true), (1, false), (29, false), (30, true)] {
        let message = recovery_notice(
            &run,
            true,
            |_| panic!("a concurrent recovery may have a different PID"),
            &mut last,
            now + Duration::from_secs(seconds),
        )
        .unwrap();
        assert_eq!(message.is_some(), expected);
        if let Some(message) = message {
            assert!(message.contains("operation lock is held"));
            assert!(message.contains(run.run_id.as_str()));
        }
    }
}

#[test]
fn repeated_apply_follows_the_lock_holder_and_observes_terminal_before_unlock_error() {
    let root = std::env::temp_dir().join(format!("cli-follow-{}", uuid::Uuid::new_v4()));
    let layout = Layout::at(&root);
    let run = interrupted(Phase::Swapping);
    let mut lock = Some(OperationLock::try_acquire(&layout).unwrap().unwrap());
    state::record_run(&layout, &run).unwrap();
    follow_with(&layout, &run, || {
        let guard = lock.take().expect("only one poll before completion");
        guard.verify(&layout).unwrap();
        let mut done = run.clone();
        done.enter(Phase::Committed, None);
        state::record_run(&layout, &done).unwrap();
        drop(guard);
    })
    .unwrap();
    assert!(lock.is_none());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn repeated_apply_without_a_lock_or_follow_file_stops_without_creating_state() {
    let root = std::env::temp_dir().join(format!("cli-follow-{}", uuid::Uuid::new_v4()));
    let layout = Layout::at(&root);
    for phase in [Phase::Swapping, Phase::Starting, Phase::WaitingReady] {
        let run = interrupted(phase);
        let error = follow_with(&layout, &run, || panic!("cannot wait without a runner"))
            .unwrap_err();
        assert!(error.to_string().contains("no runner PID is recorded"));
        assert!(!root.exists());
    }
}

// Model start_with returning a launcher PID after spawn. The reserved
// queued run on disk does not yet have a runner PID. No service is started.
fn dispatched() -> (Layout, Run) {
    let layout = Layout::at(std::env::temp_dir().join(format!("dispatch-{}", uuid::Uuid::new_v4())));
    let mut run = Run::new(
        RunKind::Apply, "r362", "0.3.0", Mode::Full,
        MigrationClass::ReloadSafe, 60, PackageRun::None,
    );
    state::record_run(&layout, &run).unwrap();
    State::update(&layout, |state| {
        state.extra.insert("runnerDispatch".into(), run.run_id.clone().into());
        state.extra.insert("runnerDispatchAt".into(), "2026-12-30T00:00:00Z".into());
    }).unwrap();
    run.runner_pid = Some(42);
    (layout, run)
}

// As in reconcile_lost_run_with when the external reservation is pending,
// return the current state without claiming, settling or dispatching it.
fn reserved(layout: &Layout, _: &Run) -> Option<Run> {
    State::try_load(layout).unwrap().run
}

#[test]
fn r3_follow_exits_only_the_observer_when_the_launcher_dies_before_handoff() {
    let (layout, initial) = dispatched();
    let before = std::fs::read(layout.state_path()).unwrap();
    let queued = state::try_read_run(&layout, &initial.run_id).unwrap().unwrap();
    let start = Instant::now();
    let seconds = std::cell::Cell::new(0);
    let error = follow_observed(
        &layout,
        &initial,
        || {
            assert!(seconds.get() < 120, "still waiting after dispatch grace");
            seconds.set(seconds.get() + 60);
        },
        || start + Duration::from_secs(seconds.get()),
        reserved,
        |pid| {
            assert_eq!(pid, 42);
            Some(false)
        },
        |_| {},
    ).unwrap_err().to_string();
    assert_eq!(seconds.get(), 120);
    for part in [initial.run_id.as_str(), "queued", "runner.log", "upgrade status --json"] {
        assert!(error.contains(part), "{error}");
    }
    assert_eq!(std::fs::read(layout.state_path()).unwrap(), before);
    assert_eq!(state::try_read_run(&layout, &initial.run_id).unwrap(), Some(queued));
    assert!(!layout.lock_path().exists());
    assert!(state::history(&layout, 1).is_empty());
    std::fs::remove_dir_all(layout.base).unwrap();
}

#[test]
fn r3_follow_waits_for_delayed_lock_then_prefers_terminal_on_unlock() {
    let (layout, initial) = dispatched();
    let start = Instant::now();
    let seconds = std::cell::Cell::new(0);
    let mut lock = None;
    let mut notices = Vec::new();
    follow_observed(
        &layout,
        &initial,
        || {
            let next = seconds.get() + 30;
            seconds.set(next);
            match next {
                90 => lock = OperationLock::try_acquire(&layout).unwrap(),
                180 => {
                    let mut done = initial.clone();
                    done.enter(Phase::Committed, None);
                    state::record_run(&layout, &done).unwrap();
                    drop(lock.take().unwrap());
                }
                _ => assert!(next < 180),
            }
        },
        || start + Duration::from_secs(seconds.get()),
        reserved,
        |_| panic!("a lock holder need not be the launcher"),
        |message| notices.push(message),
    ).unwrap();
    assert_eq!(notices.len(), 2);
    assert!(notices.iter().all(|s| s.contains("operation lock is held")));
    std::fs::remove_dir_all(layout.base).unwrap();
}

#[test]
fn r3_follow_keeps_observing_live_or_ambiguous_runner_without_relaunch() {
    for live in [Some(true), None] {
        let (layout, initial) = dispatched();
        let start = Instant::now();
        let seconds = std::cell::Cell::new(0);
        let mut notices = Vec::new();
        follow_observed(
            &layout,
            &initial,
            || {
                let next = seconds.get() + 60;
                seconds.set(next);
                let mut current = initial.clone();
                current.runner_pid = Some(84);
                current.enter(Phase::WaitingIdle, None);
                if next == 180 {
                    current.enter(Phase::Committed, None);
                }
                assert!(next <= 180);
                state::record_run(&layout, &current).unwrap();
            },
            || start + Duration::from_secs(seconds.get()),
            reserved,
            |pid| {
                assert_eq!(pid, 84, "the persisted runner supersedes the launcher");
                live
            },
            |message| notices.push(message),
        ).unwrap();
        assert!(notices.iter().any(|s| s.contains("84") && s.contains(initial.run_id.as_str())));
        assert_eq!(State::try_load(&layout).unwrap().extra["runnerDispatch"], initial.run_id);
        std::fs::remove_dir_all(layout.base).unwrap();
    }
}

#[test]
fn r3_follow_uses_the_controllers_terminal_result_even_when_run_file_lags() {
    let (layout, initial) = dispatched();
    let mut done = initial.clone();
    done.enter(Phase::Committed, None);
    let mut result = Some(done);
    let now = Instant::now();
    follow_observed(
        &layout,
        &initial,
        || panic!("terminal run must not wait"),
        || now,
        |_, _| Some(result.take().expect("repeated terminal reconciliation")),
        |_| panic!("no PID probe after a decision"),
        |_| {},
    ).unwrap();
    std::fs::remove_dir_all(layout.base).unwrap();
}

#[test]
fn r3_follow_never_treats_a_successor_as_the_original_run() {
    let (layout, initial) = dispatched();
    let successor = interrupted(Phase::Committed);
    state::record_run(&layout, &successor).unwrap();
    let before = std::fs::read(layout.state_path()).unwrap();
    let start = Instant::now();
    let elapsed = std::cell::Cell::new(0);
    let error = follow_observed(
        &layout,
        &initial,
        || assert_eq!(elapsed.replace(120), 0, "following the wrong run"),
        || start + Duration::from_secs(elapsed.get()),
        reserved,
        |_| Some(false),
        |_| {},
    ).unwrap_err().to_string();
    assert!(error.contains(initial.run_id.as_str()), "{error}");
    assert_eq!(before, std::fs::read(layout.state_path()).unwrap());
    assert_eq!(state::history(&layout, 2), vec![successor]);
    std::fs::remove_dir_all(layout.base).unwrap();
}

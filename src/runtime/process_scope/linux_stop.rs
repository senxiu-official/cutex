use std::time::Duration;

const TERM_GRACE: Duration = Duration::from_secs(5);
const KILL_GRACE: Duration = Duration::from_secs(3);
pub(super) const COLLECTION_GRACE: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Signal {
    Term,
    Kill,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    Terminated,
    ForceKilled,
    TermTimeout,
    KillTimeout,
}

/// Stop an initially populated, verified scope. Exit and collection are
/// separate: a successful signal or an empty cgroup alone is not a receipt.
pub(super) fn stop<E>(
    force: bool,
    mut signal: impl FnMut(Signal) -> Result<(), E>,
    mut wait_empty: impl FnMut(Duration) -> Result<bool, E>,
    wait_collected: impl FnOnce(Duration) -> Result<(), E>,
) -> Result<Outcome, E> {
    signal(Signal::Term)?;
    if wait_empty(TERM_GRACE)? {
        wait_collected(COLLECTION_GRACE)?;
        return Ok(Outcome::Terminated);
    }
    if !force {
        return Ok(Outcome::TermTimeout);
    }
    signal(Signal::Kill)?;
    if !wait_empty(KILL_GRACE)? {
        return Ok(Outcome::KillTimeout);
    }
    wait_collected(COLLECTION_GRACE)?;
    Ok(Outcome::ForceKilled)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    #[test]
    fn slow_term_exit_waits_for_collection_without_kill() {
        let signals = RefCell::new(Vec::new());
        let outcome = stop(
            true,
            |signal| {
                signals.borrow_mut().push(signal);
                Ok::<_, ()>(())
            },
            |grace| Ok(grace >= Duration::from_millis(2030)),
            |grace| {
                assert!(grace >= Duration::from_millis(2030));
                assert_eq!(*signals.borrow(), [Signal::Term]);
                Ok(())
            },
        );
        assert_eq!(outcome, Ok(Outcome::Terminated));
    }

    #[test]
    fn kill_requires_both_empty_cgroup_and_collected_scope() {
        let signals = RefCell::new(Vec::new());
        let mut windows = Vec::new();
        let outcome = stop(
            true,
            |signal| {
                signals.borrow_mut().push(signal);
                Ok::<_, ()>(())
            },
            |grace| {
                windows.push(grace);
                Ok(signals.borrow().last() == Some(&Signal::Kill))
            },
            |grace| {
                assert_eq!(*signals.borrow(), [Signal::Term, Signal::Kill]);
                assert_eq!(grace, COLLECTION_GRACE);
                Ok(())
            },
        );
        assert_eq!(windows, [TERM_GRACE, KILL_GRACE]);
        assert_eq!(outcome, Ok(Outcome::ForceKilled));
    }

    #[test]
    fn still_populated_after_kill_is_failure() {
        let mut signals = Vec::new();
        let outcome = stop(
            true,
            |signal| {
                signals.push(signal);
                Ok::<_, ()>(())
            },
            |_| Ok(false),
            |_| panic!("a populated scope cannot be collected"),
        );
        assert_eq!(signals, [Signal::Term, Signal::Kill]);
        assert_eq!(outcome, Ok(Outcome::KillTimeout));
    }

    #[test]
    fn graceful_only_stop_never_sends_kill() {
        let outcome = stop(
            false,
            |signal| {
                assert_eq!(signal, Signal::Term);
                Ok::<_, ()>(())
            },
            |_| Ok(false),
            |_| panic!("scope never emptied"),
        );
        assert_eq!(outcome, Ok(Outcome::TermTimeout));
    }

    #[test]
    fn unconfirmed_collection_is_failure_even_after_process_exit() {
        for stopped_by_term in [true, false] {
            let outcome = stop(
                true,
                |_| Ok(()),
                |grace| Ok(stopped_by_term || grace == KILL_GRACE),
                |_| Err("scope collection unconfirmed"),
            );
            assert_eq!(outcome, Err("scope collection unconfirmed"));
        }
    }
}

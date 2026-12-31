//! Reconcile against the scheduler's existing authenticated candidate pass.
//! One volatile slot per durable operation. A slot is never authority to run:
//! the worker must still win a fresh, fenced claim after the attempt yields.
use super::super::{
    external_command, external_watch, runtime, Guards, Phase, Submission, WakeCondition,
};
use super::{Cancel, Completion, Context, Outcome, Spec};
use crate::asks::{
    model::{AskRecord, AttemptState, ExecutionState},
    pause_admission,
    store::{AskState, AskStore},
};
use chrono::{DateTime, Utc};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Mutex, OnceLock},
};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Key {
    dir: PathBuf,
    ask_id: String,
    revision: u64,
    operation: String,
}

struct Job {
    ctx: Context,
    spec: Spec,
    baseline: serde_json::Value,
    recover: bool,
}

#[derive(Clone, Copy)]
struct Admission {
    permitted: bool,
    can_start: bool,
    expired: bool,
}

#[derive(Default)]
pub(crate) struct Batch(HashMap<Key, Admission>);

impl Batch {
    pub(crate) fn collect(
        &mut self,
        store: &AskStore,
        ask: &AskRecord,
        guards: Guards,
        now: DateTime<Utc>,
    ) {
        let Some(record) = ask.bounded_continuation.current.as_ref() else {
            return;
        };
        let Some(plan) = record.external.as_ref() else {
            return;
        };
        if record.state != Phase::Waiting
            || record.running_attempt.is_some()
            || record.declaration.yielded_at.is_none()
            || plan.result.is_some()
            || guards.cancelled()
            || ask.follow_up_ended
        {
            return;
        }
        let key = Key {
            dir: store.dir().to_owned(),
            ask_id: ask.ask_id.clone(),
            revision: record.declaration.revision,
            operation: plan.context.operation_id.clone(),
        };
        let expired = now >= plan.context.deadline_at;
        // Recovery of a claimed command only checks its receipt and cleans up.
        self.0.insert(
            key,
            Admission {
                permitted: guards.permission_valid,
                expired,
                can_start: plan.command_claimed
                    || expired
                    || (!guards.paused
                        && guards.permission_valid
                        && guards.occurrence_valid
                        && !guards.restarting),
            },
        );
    }
}

fn live<'a>(state: &'a AskState, key: &Key) -> Option<&'a AskRecord> {
    let ask = state.asks.get(&key.ask_id)?;
    let record = ask.bounded_continuation.current.as_ref()?;
    let plan = record.external.as_ref()?;
    let attempt = ask.current_attempt()?;
    (ask.remote.is_none()
        && ask.is_open()
        && ask.execution == ExecutionState::Running
        && !ask.follow_up_ended
        && !attempt.stop_requested
        && attempt.state == AttemptState::Yielded
        && !runtime::ancestor_stopped(state, ask)
        && record.state == Phase::Waiting
        && record.running_attempt.is_none()
        && record.declaration.revision == key.revision
        && record.declaration.yielded_at.is_some()
        && record
            .wake
            .as_ref()
            .is_some_and(|w| matches!(w.submission, Submission::Unclaimed))
        && record.declaration.source == plan.context.attempt
        && runtime::attempt_identity(ask, attempt.n).as_ref() == Some(&plan.context.attempt)
        && plan.context.operation_id == key.operation
        && plan.result.is_none())
    .then_some(ask)
}

fn claim(store: &AskStore, key: &Key) -> anyhow::Result<Option<Job>> {
    pause_admission::with_state_or(store, None, |state, authority| {
        let ask = live(state, key)?;
        let record = ask.bounded_continuation.current.as_ref()?;
        let plan = record.external.as_ref()?;
        let (spec, _) = record
            .declaration
            .wake
            .as_ref()
            .and_then(WakeCondition::external)?;
        let now = Utc::now();
        let handler = &plan.context.attempt.owner_session_id;
        let expired = now >= plan.context.deadline_at;
        if !plan.command_claimed
            && !expired
            && (state.pauses.contains_key(handler)
                || pause_admission::is_paused_in(state, authority, handler))
        {
            return None;
        }
        let job = Job {
            ctx: plan.context.clone(),
            baseline: plan.baseline.clone(),
            spec,
            recover: plan.command_claimed,
        };
        if matches!(job.spec, Spec::Command { .. }) && !job.recover && !expired {
            state.update_ask(&key.ask_id, now, |ask| {
                let record = ask
                    .bounded_continuation
                    .current
                    .as_mut()
                    .expect("fenced record");
                record
                    .external
                    .as_mut()
                    .expect("fenced operation")
                    .command_claimed = true;
            });
        }
        Some(job)
    })
}

fn earned_wait(result: &Completion, elapsed: std::time::Duration) -> bool {
    elapsed.as_secs() >= u64::from(super::super::MIN_WAKE_SECONDS)
        && matches!(
            result,
            Completion::Satisfied
                | Completion::Http { status: 200..=399 }
                | Completion::Command {
                    exit_code: Some(0),
                    ..
                }
        )
}

fn finish(
    store: &AskStore,
    key: &Key,
    outcome: Outcome,
    recovered: bool,
    elapsed: std::time::Duration,
) -> anyhow::Result<bool> {
    store.with_records(&[&key.ask_id], |state| {
        let Some(ask) = live(state, key) else {
            return false;
        };
        let record = ask
            .bounded_continuation
            .current
            .as_ref()
            .expect("fenced record");
        let plan = record.external.as_ref().expect("fenced operation");
        let now = Utc::now();
        // Both run and recover return Command only for a durable receipt
        // with finished_at < deadline_at. Waiting for this store lock or a
        // daemon restart must not turn the same receipt into a timeout.
        let keep_command = plan.command_claimed
            && (matches!(outcome, Outcome::Command { .. })
                || (recovered && matches!(outcome, Outcome::Interrupted)));
        let result = if now >= plan.context.deadline_at && !keep_command {
            Completion::Timeout
        } else {
            Completion::from_outcome(outcome)
        };
        state.update_ask(&key.ask_id, now, |ask| {
            let data = &mut ask.bounded_continuation;
            let due = data.external_due(now);
            data.waited_external_wake = if !recovered && earned_wait(&result, elapsed) {
                data.current
                    .as_ref()
                    .and_then(|r| r.wake.as_ref())
                    .map(|w| w.id.clone())
            } else {
                None
            };
            let record = ask
                .bounded_continuation
                .current
                .as_mut()
                .expect("fenced record");
            let external = record.external.as_mut().expect("fenced operation");
            external.result = Some(result);
            external.baseline = serde_json::Value::Null;
            record.next_wake_at = Some(due);
            record.revision += 1;
        });
        runtime::changed_and_notice(state, &key.ask_id, None, now);
        true
    })
}

fn monitor(store: &AskStore, key: &Key, cancel: &Cancel) -> anyhow::Result<()> {
    let Some(job) = claim(store, key)? else {
        return Ok(());
    };
    // Neither authority nor AskStore is held below. Recheck the exact
    // occurrence after the durable launch claim, before touching the host.
    let mut elapsed = std::time::Duration::ZERO;
    let result = if job.recover {
        external_command::recover(&job.ctx, &job.spec, &job.baseline)
    } else if Utc::now() >= job.ctx.deadline_at {
        Outcome::Timeout
    } else if cancel.is_cancelled() || !store.inspect(|s| live(s, key).is_some())? {
        Outcome::Cancelled
    } else if matches!(job.spec, Spec::Command { .. }) {
        // Slot contention and post-exit cleanup cannot earn wait credit.
        let (outcome, waited) =
            external_command::run_measured(&job.ctx, &job.spec, &job.baseline, cancel);
        elapsed = waited;
        outcome
    } else {
        let started = std::time::Instant::now();
        let outcome = external_watch::run(&job.ctx, &job.spec, &job.baseline, cancel);
        elapsed = started.elapsed();
        outcome
    };
    let has_receipt = matches!(result, Outcome::Command { .. });
    let committed = finish(store, key, result, job.recover, elapsed)?;
    if committed && has_receipt {
        // Outside AskStore. An unresolved or superseded operation retains all evidence.
        external_command::retire(&job.ctx, &job.spec, &job.baseline);
    }
    Ok(())
}

fn registry() -> &'static Mutex<HashMap<Key, Cancel>> {
    static RUNNING: OnceLock<Mutex<HashMap<Key, Cancel>>> = OnceLock::new();
    RUNNING.get_or_init(Default::default)
}

struct Slot(Key);
impl Drop for Slot {
    fn drop(&mut self) {
        registry()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.0);
    }
}

pub(in crate::asks::continuation) fn reconcile(store: &AskStore, batch: Batch) {
    let (cancel, launch) = {
        let mut running = registry().lock().unwrap_or_else(|e| e.into_inner());
        let cancel: Vec<_> = running
            .iter()
            .filter(|(key, _)| {
                key.dir == store.dir() && batch.0.get(key).is_none_or(|a| a.expired || !a.permitted)
            })
            .map(|(_, c)| c.clone())
            .collect();
        let mut launch = Vec::new();
        for (key, admission) in batch.0 {
            if !admission.can_start || running.contains_key(&key) {
                continue;
            }
            let cancel = Cancel::new();
            running.insert(key.clone(), cancel.clone());
            launch.push((key, cancel));
        }
        (cancel, launch)
    };
    for signal in cancel {
        signal.cancel()
    }
    for (key, cancel) in launch {
        let slot = Slot(key.clone());
        let worker = store.clone();
        #[cfg(test)]
        let selected = crate::config::instance::selected().ok();
        let started = std::thread::Builder::new()
            .name("cutex-condition".into())
            .spawn(move || {
                #[cfg(test)]
                if let Some(selection) = selected {
                    crate::config::instance::set_test_selection(selection)
                }
                if monitor(&worker, &slot.0, &cancel).is_err() {
                    // A claimed command will reconcile its receipt on the next
                    // pass. Never retry its launch in this worker.
                    eprintln!("delegation condition store unavailable, reconciliation deferred");
                }
            });
        if started.is_err() {
            let _ = finish(
                store,
                &key,
                Outcome::Failed("watchUnavailable"),
                false,
                std::time::Duration::ZERO,
            );
        }
    }
}

#[cfg(test)]
pub(in crate::asks::continuation) mod probe {
    use super::*;
    pub struct Operation(Key);
    impl Operation {
        pub fn at(store: &AskStore, id: &str) -> Self {
            let state = store.snapshot().unwrap();
            let r = state.asks[id]
                .bounded_continuation
                .current
                .as_ref()
                .unwrap();
            Self(Key {
                dir: store.dir().to_owned(),
                ask_id: id.into(),
                revision: r.declaration.revision,
                operation: r.external.as_ref().unwrap().context.operation_id.clone(),
            })
        }
        pub fn with_waiting_monitor(&self, test: impl FnOnce(&Cancel)) {
            let cancel = Cancel::new();
            let _slot = Slot(self.0.clone());
            assert!(registry()
                .lock()
                .unwrap()
                .insert(self.0.clone(), cancel.clone())
                .is_none());
            test(&cancel);
        }
        pub fn finish(&self, store: &AskStore, outcome: Outcome) -> bool {
            finish(store, &self.0, outcome, false, std::time::Duration::ZERO).unwrap()
        }
        pub fn finish_after(&self, store: &AskStore, outcome: Outcome, elapsed: u64) -> bool {
            finish(
                store,
                &self.0,
                outcome,
                false,
                std::time::Duration::from_secs(elapsed),
            )
            .unwrap()
        }
        pub fn claim(&self, store: &AskStore) -> Option<bool> {
            claim(store, &self.0).unwrap().map(|job| job.recover)
        }
    }
}

#[test]
fn only_observed_successful_waits_earn_credit() {
    use std::time::Duration;
    let minute = Duration::from_secs(60);
    assert!(earned_wait(&Completion::Satisfied, minute));
    assert!(!earned_wait(
        &Completion::Satisfied,
        Duration::from_millis(59_999)
    ));
    for result in [
        Completion::Timeout,
        Completion::Failed {
            code: "failed".into(),
        },
        Completion::Interrupted,
        Completion::Http { status: 503 },
        Completion::Command {
            exit_code: Some(1),
            tail: String::new(),
        },
    ] {
        assert!(!earned_wait(&result, minute));
    }
}

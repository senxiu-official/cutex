//! Startup recovery. Only a second observation of the same workspace hold
//! can consume a restore intent. Queue delays are never evidence of a hold.
use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use uuid::Uuid;

const POLL: Duration = Duration::from_secs(1);
const RESCAN: Duration = Duration::from_secs(15);

#[derive(Debug)]
pub(crate) enum Next {
    Done,
    Busy,
    Maintenance,
    RetryStart(String),
    After(Duration),
}

struct Entry {
    id: String,
    due: Instant,
    migration: Option<(Uuid, Instant)>,
    busy_until: Option<Instant>,
    deferred: bool,
    retries: usize,
}

pub(crate) struct Attempt<'a> {
    entry: &'a mut Entry,
    now: &'a dyn Fn() -> Instant,
    budget: Duration,
}

impl Attempt<'_> {
    /// Called under the session reservation, with the current migration ID.
    /// The timeout effect also runs under that reservation, never in a sweep
    /// over stale results after unrelated launches.
    pub(crate) fn held(
        &mut self,
        token: Uuid,
        on_timeout: impl FnOnce() -> anyhow::Result<()>,
    ) -> anyhow::Result<Next> {
        let now = (self.now)();
        let entry = &mut *self.entry;
        entry.busy_until = None;
        entry.retries = 0;
        let deadline = match entry.migration {
            Some((previous, deadline)) if previous == token => deadline,
            _ => {
                let deadline = now + self.budget;
                entry.migration = Some((token, deadline));
                deadline
            }
        };
        if now >= deadline {
            if !stopping() {
                on_timeout()?;
            }
            Ok(Next::Done)
        } else {
            Ok(Next::After(POLL.min(deadline - now)))
        }
    }
}

fn stopping() -> bool {
    cutex::app_server::runtime::acp_daemon_stopping()
}

type Queue = Mutex<VecDeque<Entry>>;

fn queue(ids: Vec<String>, due: Instant) -> Queue {
    Mutex::new(
        ids.into_iter()
            .map(|id| Entry {
                id,
                due,
                migration: None,
                busy_until: None,
                deferred: false,
                retries: 0,
            })
            .collect(),
    )
}

pub(super) fn run(
    ids: Vec<String>,
    log_code: &str,
    deferred: impl Fn(&str, Option<&str>) -> anyhow::Result<bool> + Sync,
    attempt: impl Fn(&str, &mut Attempt<'_>) -> anyhow::Result<Next> + Sync,
) {
    let parallel = ids.len() > 1;
    let queue = queue(ids, Instant::now());
    let worker = || {
        drain(
            &queue,
            log_code,
            super::WORKSPACE_RESTORE_WAIT,
            &deferred,
            &attempt,
            Instant::now,
            std::thread::sleep,
        )
    };
    // One helper at most per existing startup worker. On resource pressure
    // the original worker can still drain the entire queue on its own.
    std::thread::scope(|scope| {
        if parallel {
            if let Err(error) = std::thread::Builder::new()
                .name("cutex-restore-helper".into())
                .spawn_scoped(scope, &worker)
            {
                eprintln!("{log_code}: restore helper unavailable: {error}");
            }
        }
        worker();
    });
}

fn drain(
    queue: &Queue,
    log_code: &str,
    budget: Duration,
    mut deferred: impl FnMut(&str, Option<&str>) -> anyhow::Result<bool>,
    mut attempt: impl FnMut(&str, &mut Attempt<'_>) -> anyhow::Result<Next>,
    now: impl Fn() -> Instant,
    sleep: impl Fn(Duration),
) {
    while !stopping() {
        // A worker owns an entry until it finishes or schedules a retry.
        // Never hold the queue mutex across sleep, admission or start.
        let mut entry = {
            let mut pending = queue.lock().unwrap();
            let Some(first) = pending.front() else { return };
            let delay = first.due.saturating_duration_since(now());
            if !delay.is_zero() {
                drop(pending);
                sleep(delay);
                continue;
            }
            pending.pop_front().unwrap()
        };
        let id = entry.id.clone();
        let result = attempt(&id, &mut Attempt { entry: &mut entry, now: &now, budget });
        // The attempt has released its permits. A migration or an actual
        // start ends this admission wait, even if it needs a separate retry.
        if !matches!(result, Ok(Next::Busy | Next::Maintenance)) {
            entry.busy_until = None;
            if entry.deferred {
                match deferred(&id, None) {
                    Ok(false) if matches!(result, Ok(Next::After(_) | Next::RetryStart(_))) => continue,
                    Err(error) => eprintln!("{log_code} ({id}): clear admission status: {error:#}"),
                    _ => (),
                }
                entry.deferred = false;
            }
        }
        let delay = match result {
            Ok(Next::Done) => continue,
            Ok(reason @ (Next::Busy | Next::Maintenance)) => {
                let now = now();
                let limit = *entry.busy_until.get_or_insert(now + budget);
                let maintenance = matches!(reason, Next::Maintenance);
                if !maintenance && !entry.deferred && now < limit {
                    POLL.min(limit - now)
                } else {
                    if stopping() { return; }
                    // Only unclaimed work is eligible for the slower rescan.
                    // Revalidate the same request even if the lane stays busy.
                    let code = if maintenance { "maintenance_in_progress" } else { "admission_busy" };
                    match deferred(&id, Some(code)) {
                        Ok(false) => continue,
                        Ok(true) => (),
                        Err(error) => eprintln!("{log_code} ({id}): defer admission: {error:#}"),
                    }
                    entry.deferred = true;
                    RESCAN
                }
            }
            Ok(Next::After(delay)) => delay,
            Ok(Next::RetryStart(reason)) => {
                let Some(delay) = [250, 1_000].get(entry.retries).copied() else {
                    eprintln!("{log_code} ({id}): {reason}");
                    continue;
                };
                entry.retries += 1;
                Duration::from_millis(delay)
            }
            Err(error) => {
                eprintln!("{log_code} ({id}): {error:#}");
                continue;
            }
        };
        entry.due = now() + delay;
        let mut pending = queue.lock().unwrap();
        let index = pending.partition_point(|other| other.due <= entry.due);
        pending.insert(index, entry);
    }
}

#[cfg(test)]
pub(super) fn retry_with_clock(
    ids: Vec<String>,
    log_code: &str,
    budget: Duration,
    attempt: impl FnMut(&str, &mut Attempt<'_>) -> anyhow::Result<Next>,
    now: impl Fn() -> Instant,
    sleep: impl Fn(Duration),
) {
    drain(&queue(ids, now()), log_code, budget, |_, _| Ok(true), attempt, now, sleep);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn workspace_restore_observes_each_migration_before_timing_out() {
        let start = Instant::now();
        let clock = Cell::new(start);
        let tokens = [Uuid::new_v4(), Uuid::new_v4()];
        let mut failures = Vec::new();
        let budget = Duration::from_secs(2);
        retry_with_clock(
            vec!["slow".into(), "held".into(), "busy".into()],
            "fixture",
            budget,
            |id, attempt| {
                let elapsed = clock.get() - start;
                match id {
                    "slow" => {
                        clock.set(clock.get() + budget);
                        Ok(Next::Done)
                    }
                    "busy" if elapsed < budget + RESCAN => Ok(Next::Busy),
                    "busy" => Ok(Next::Done),
                    _ => {
                        // The original migration ended. A different operation
                        // now holds this session and must get its own check.
                        let token = tokens[usize::from(elapsed > budget)];
                        attempt.held(token, || {
                            failures.push((token, elapsed));
                            Ok(())
                        })
                    }
                }
            },
            || clock.get(),
            |delay| clock.set(clock.get() + delay),
        );
        assert_eq!(failures, [(tokens[1], Duration::from_secs(5))]);
    }

    #[test]
    fn workspace_restore_retries_starts_without_delaying_ready_work_or_overriding_stop() {
        let start = Instant::now();
        let clock = Cell::new(start);
        let mut starts = Vec::new();
        let mut intended = true;
        retry_with_clock(
            vec!["retry".into(), "cancel".into(), "other".into()],
            "fixture",
            super::super::WORKSPACE_RESTORE_WAIT,
            |id, _| {
                let elapsed = (clock.get() - start).as_millis();
                if id == "other" {
                    intended = false;
                    starts.push((id.to_owned(), elapsed));
                    return Ok(Next::Done);
                }
                super::super::restore_acp_agent(
                    || Ok(id != "cancel" || intended),
                    || {
                        starts.push((id.to_owned(), elapsed));
                        Err(cutex::management::v2::user_input::UserInputExecutionError {
                            stage: "runtime".into(),
                            code: "temporary".into(),
                            message: "fixture".into(),
                            retryable: true,
                            details: serde_json::json!({}),
                            outcome_unknown: false,
                        })
                    },
                )
            },
            || clock.get(),
            |delay| clock.set(clock.get() + delay),
        );
        assert_eq!(
            starts,
            [
                ("retry".into(), 0),
                ("cancel".into(), 0),
                ("other".into(), 0),
                ("retry".into(), 250),
                ("retry".into(), 1_250),
            ]
        );
    }

    #[test]
    fn workspace_restore_rescans_after_admission_budget() {
        let start = Instant::now();
        let clock = Cell::new(start);
        let mut observed = Vec::new();
        retry_with_clock(
            vec!["session".into()],
            "fixture",
            Duration::from_secs(2),
            |_, _| {
                let elapsed = (clock.get() - start).as_secs();
                observed.push(elapsed);
                assert!(observed.len() <= 5, "busy rescan must back off");
                Ok(if elapsed < 18 { Next::Busy } else { Next::Done })
            },
            || clock.get(),
            |delay| clock.set(clock.get() + delay),
        );
        assert_eq!(observed, [0, 1, 2, 17, 32], "admission release was never rescanned");
    }

    #[test]
    fn workspace_restore_rechecks_both_pending_requests_after_busy_and_maintenance() {
        use cutex::session::runtime_intent as intent;
        use serde_json::json;
        let _home = crate::cli_app::test_home::IsolatedTestHome::new_private("restore-rescan").unwrap();
        let path = intent::store_path().unwrap();
        let (acp, boot) = ("cutex.acp", "cutex.boot");
        let epoch = "test-epoch";
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, json!({
            "intents": {(acp): {"lastOnlineAt":"t1", "restoreEpoch":epoch}},
            "bootOnline": {"epoch":epoch, "detectedAt":"t0", "pending":[boot], "failures":{}}
        }).to_string()).unwrap();
        let original = intent::load().unwrap().intents[acp].clone();
        let start = Instant::now();
        let clock = Cell::new(start);
        let mut starts = Vec::new();
        let mut visible = Vec::new();
        drain(
            &queue(vec![acp.into(), boot.into()], start), "fixture", Duration::from_secs(2),
            |id, code| {
                let expected = (id == acp).then_some(&original);
                let pending = intent::set_restore_deferred(epoch, id, expected, code)?;
                if let Some(code) = code {
                    assert!(pending);
                    visible.push((id.to_owned(), code.to_owned(), (clock.get() - start).as_secs()));
                }
                Ok(pending)
            },
            |id, _| {
                let elapsed = (clock.get() - start).as_secs();
                assert!(elapsed <= 32);
                if elapsed < 3 { return Ok(Next::Busy); }
                assert!(intent::pending_boot_online(epoch)?.contains(boot) || id == acp);
                if elapsed == 17 { return Ok(Next::Maintenance); }
                if id == boot {
                    assert!(intent::claim_boot_online(epoch, id)?);
                    starts.push(id.to_owned());
                    return Ok(Next::Done);
                }
                super::super::restore_acp_agent(
                    || {
                        let state = intent::load()?;
                        Ok(state.intents.get(id) == Some(&original) && state.acp_restore_pending(epoch, id))
                    },
                    || {
                        starts.push(id.to_owned());
                        intent::note_online_at(&path, id, "t2").unwrap();
                        Ok(json!({"status":"online"}))
                    },
                )
            },
            || clock.get(),
            |delay| {
                assert!(!delay.is_zero());
                clock.set(clock.get() + delay);
            },
        );
        assert_eq!(starts, [acp, boot]);
        for (i, id) in [acp, boot].into_iter().enumerate() {
            assert_eq!(visible[i], (id.into(), "admission_busy".into(), 2));
            assert_eq!(visible[i + 2], (id.into(), "maintenance_in_progress".into(), 17));
        }
        assert_eq!(visible.len(), 4);
        assert!(!intent::claim_boot_online(epoch, boot).unwrap());
        let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert!(saved["bootOnline"].get("deferred").is_none());
    }

    #[test]
    fn workspace_restore_busy_expiry_keeps_the_migration_failure_path_unused() {
        let start = Instant::now();
        let clock = Cell::new(start);
        let mut observed = Vec::new();
        let token = Uuid::new_v4();
        drain(
            &queue(vec!["session".into()], start),
            "fixture",
            Duration::from_secs(2),
            |_, reason| {
                assert_eq!(reason, Some("admission_busy"));
                Ok(false) // The owner has withdrawn this pending intent.
            },
            |_, attempt| {
                let elapsed = (clock.get() - start).as_secs();
                observed.push(elapsed);
                if elapsed == 0 {
                    return attempt.held(token, || panic!("fresh hold cannot time out"));
                }
                Ok(Next::Busy)
            },
            || clock.get(),
            |delay| clock.set(clock.get() + delay),
        );
        assert_eq!(observed, [0, 1, 2, 3]);
    }

    #[test]
    fn workspace_restore_timeout_skips_owner_stop_and_a_live_binding() {
        use cutex::session::model::{
            CutexAppServerRuntimeBinding, CutexAppServerTransport, CutexSessionRecord,
        };
        let _home = crate::cli_app::test_home::IsolatedTestHome::new_private("restore-timeout").unwrap();
        let id = "cutex.restore-timeout";
        let mut record = CutexSessionRecord::new(
            id.into(), None, "fixture".into(), ".".into(), None,
        ).unwrap();
        record.workspace_migration_id = Some(Uuid::new_v4());
        let eligible = super::super::migration_timeout_eligible;
        let asks = cutex::asks::store::AskStore::open_default().unwrap();
        assert!(eligible(&record).unwrap());
        asks.with_state(|state| state.owner_offline.insert(id.into())).unwrap();
        assert!(!eligible(&record).unwrap());
        asks.with_state(|state| state.owner_offline.remove(id)).unwrap();
        assert!(eligible(&record).unwrap());
        // Our own test process is the only PID probed. No endpoint is opened.
        record.app_server_runtime = Some(CutexAppServerRuntimeBinding {
            transport: CutexAppServerTransport::LoopbackWebSocket,
            endpoint: String::new(),
            pid: std::process::id(),
            runtime_dir: String::new(),
            launched_profile: None,
            launched_profile_id: None,
            launch_profile_source: None,
            linux_scope: false,
            auth_token_path: None,
            diagnostic_journal_path: String::new(),
            schema_version: String::new(),
            schema_sha256: String::new(),
            started_at: String::new(),
        });
        assert!(!eligible(&record).unwrap());
    }

    #[test]
    fn workspace_restore_slow_launch_does_not_own_the_queue() {
        let (release, wait) = std::sync::mpsc::channel();
        let wait = Mutex::new(wait);
        run(vec!["slow".into(), "other".into()], "fixture", |_, _| unreachable!(), |id, _| {
            if id == "slow" {
                wait.lock().unwrap().recv_timeout(Duration::from_secs(5)).unwrap();
            } else {
                release.send(()).unwrap();
            }
            Ok(Next::Done)
        });
    }
}

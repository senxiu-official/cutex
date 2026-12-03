use std::time::{Duration, Instant};

use cutex::asks::pause_admission::{self, Gate};
use cutex::asks::store::AskStore;
use cutex::session::model::CutexSessionRecord;
use cutex::session::store::shared_session_row;

use super::ManagementAskRuntime;

pub(super) struct Retry {
    command_id: String,
    generation: u64,
    delay: Duration,
    next: Instant,
}

impl Retry {
    fn matches(&self, command_id: &str, generation: u64) -> bool {
        self.command_id == command_id && self.generation == generation
    }

    fn after_failure(previous: Option<Self>, command_id: &str, generation: u64, now: Instant) -> Self {
        let delay = previous
            .filter(|previous| previous.matches(command_id, generation))
            .map_or(Duration::from_secs(1), |previous| {
                (previous.delay * 2).min(Duration::from_secs(30))
            });
        Self { command_id: command_id.into(), generation, delay, next: now + delay }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Binding {
    Settled,
    Waiting,
    Native,
    Claude,
}

fn binding(record: &CutexSessionRecord, claude_connected: bool) -> Binding {
    // ACP cancel has no input gate.
    if record.dsh_session.is_some() {
        return Binding::Settled;
    }
    if record.is_retired() || record.app_server_launch_claim_id.is_some() || record.pending_launch_id.is_some() {
        return Binding::Waiting;
    }
    if record.claude_session.is_some() {
        return if claude_connected { Binding::Claude } else { Binding::Waiting };
    }
    if record.app_server_runtime.is_some() {
        return if record.explicit_launch.is_some() { Binding::Native } else { Binding::Waiting };
    }
    // Native can replay the durable DispatchGate fact on its next launch.
    // Only a known never-launched session proves there is no gate to resume.
    if record.runtime_history_known && record.runtime_generation == 0
        && record.runtime_pid.is_none() && record.alden_pid.is_none() && record.current_runtime_agent_id.is_none()
    {
        return Binding::Settled;
    }
    Binding::Waiting
}

impl ManagementAskRuntime {
    pub(super) fn dispatch_gate_resume(&self, session: &str, command_id: &str) -> bool {
        let record = match shared_session_row(session) {
            Ok(Some(record)) => record,
            Ok(None) => {
                self.resume_retries.lock().unwrap_or_else(|e| e.into_inner()).remove(session);
                return true;
            }
            Err(_) => return false,
        };
        let generation = record.runtime_generation;
        let claude_connected = record.claude_session.is_some()
            && super::super::claude_runtime::manager().status(session).ok().flatten()
                .is_some_and(|status| status.connected && status.runtime_generation == generation);
        let binding = binding(&record, claude_connected);
        let mut retries = self.resume_retries.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(binding, Binding::Settled | Binding::Waiting) {
            retries.remove(session);
            return binding == Binding::Settled;
        }
        if retries.get(session).is_some_and(|retry| {
            retry.matches(command_id, generation) && Instant::now() < retry.next
        }) {
            return false;
        }
        drop(retries);

        let result = (|| {
            if pause_admission::gate_bounded(&AskStore::open_default()?, session)? != Gate::Open {
                return Ok(false);
            }
            match binding {
                Binding::Claude => super::super::asks_claude::resume(session, Some(generation))?,
                Binding::Native => self.with_client(session, generation, |client| {
                    if client.supports_gate_control() {
                        client.resume_gate()?;
                    }
                    Ok::<_, anyhow::Error>(())
                })??,
                Binding::Waiting | Binding::Settled => unreachable!("no live binding"),
            }
            Ok::<_, anyhow::Error>(true)
        })();
        let mut retries = self.resume_retries.lock().unwrap_or_else(|e| e.into_inner());
        let previous = retries.remove(session);
        if matches!(result, Ok(true)) {
            return true;
        }
        retries.insert(session.to_string(), Retry::after_failure(previous, command_id, generation, Instant::now()));
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cutex::asks::{control, scheduler};
    use cutex::session::{model::CutexSessionStore, store::save_cutex_session_store};

    #[test]
    fn offline_commands_settle_only_with_positive_evidence() {
        let home = crate::cli_app::test_home::IsolatedTestHome::new_private("resume-gate").unwrap();
        let root = home.root().display().to_string();
        let mut sessions = CutexSessionStore::default();
        for (id, known, generation, starting) in [
            ("cutex.never", true, 0, false),
            ("cutex.offline", true, 5, false),
            ("cutex.starting", true, 0, true),
            ("cutex.legacy", false, 0, false),
        ] {
            let mut record = CutexSessionRecord::new(id.into(), None, "private".into(), root.clone(), None).unwrap();
            record.runtime_history_known = known;
            record.runtime_generation = generation;
            record.app_server_launch_claim_id = starting.then(|| "private-claim".to_string());
            sessions.sessions.insert(id.into(), record);
        }
        save_cutex_session_store(&sessions).unwrap();
        let store = AskStore::open_default().unwrap();
        let now = chrono::Utc::now();
        let waiting = ["cutex.offline", "cutex.starting", "cutex.legacy"];
        store.with_state(|state| {
            for id in waiting.into_iter().chain(["cutex.never", "cutex.missing"]) {
                control::owner_resume(state, id, "test", now);
            }
        }).unwrap();
        let runtime = ManagementAskRuntime::default();
        for _ in 0..2 {
            scheduler::run_commands(&runtime, &store, now).unwrap();
            store.inspect(|state| {
                for id in waiting {
                    assert!(control::gate_resume_queued(state, id));
                }
                assert!(!control::gate_resume_queued(state, "cutex.never"));
                assert!(!control::gate_resume_queued(state, "cutex.missing"));
            }).unwrap();
            assert!(runtime.resume_retries.lock().unwrap().is_empty(), "waiting does not attempt RPC");
        }
    }

    #[test]
    fn retry_delay_caps_and_resets_for_a_new_command_or_runtime() {
        let now = Instant::now();
        let mut retry = None;
        for seconds in [1, 2, 4, 8, 16, 30, 30] {
            let next = Retry::after_failure(retry, "cmd", 1, now);
            assert_eq!(next.next - now, Duration::from_secs(seconds));
            retry = Some(next);
        }
        let previous = retry.unwrap();
        assert!(!previous.matches("new-cmd", 1));
        assert!(!previous.matches("cmd", 2));
        assert_eq!(Retry::after_failure(Some(previous), "cmd", 2, now).delay, Duration::from_secs(1));
    }
}

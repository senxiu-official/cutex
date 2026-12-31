//! Coalesce lifecycle refreshes, not their observations. Every retry loads
//! new session records, runtime status and the current durable Ask position.
use super::{
    merge_presence, observe_presence, reconcile_abandoned_wakes, AskStore, ObservedPresence,
};
use cutex::asks::{
    project_control,
    store::{AskState, Presence},
};
use cutex::session::store::with_cutex_session_store;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, OnceLock,
};

type Proofs = BTreeMap<String, Arc<Option<u64>>>;
static RETRY: AtomicBool = AtomicBool::new(false);
fn pending() -> std::sync::MutexGuard<'static, Proofs> {
    static PENDING: OnceLock<Mutex<Proofs>> = OnceLock::new();
    PENDING
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

pub(super) fn retry_due() -> bool {
    RETRY.swap(false, Ordering::AcqRel)
}

fn acknowledge(observed: &Proofs) {
    if observed.is_empty() {
        return;
    }
    let mut tickets = pending();
    for (session, proof) in observed {
        if tickets
            .get(session)
            .is_some_and(|ticket| Arc::ptr_eq(ticket, proof))
        {
            tickets.remove(session);
        }
    }
}

fn merged(
    state: &AskState,
    projects: &project_control::ProjectControlState,
    id: &str,
    observed: ObservedPresence,
    proven: Option<u64>,
) -> Presence {
    let previous = state.presence.get(id);
    let paused = state.pauses.contains_key(id)
        || previous.is_some_and(|p| p.agent_pause.is_some())
        || project_control::is_paused_in(projects, id);
    merge_presence(observed, previous, proven, paused)
}

fn batch(
    state: &AskState,
    projects: &project_control::ProjectControlState,
    observed: &[(String, ObservedPresence)],
    absent: &BTreeSet<String>,
    proofs: &Proofs,
) -> BTreeMap<String, Presence> {
    let mut presence = BTreeMap::new();
    for (id, observation) in observed {
        let proven = proofs.get(id).and_then(|p| **p);
        presence.insert(
            id.clone(),
            merged(state, projects, id, observation.clone(), proven),
        );
    }
    for control in projects.projects.values().filter(|p| p.pause_id.is_some()) {
        for id in &control.members {
            let entry = presence.entry(id.clone()).or_insert_with(|| Presence {
                last_owner_activity_at: state
                    .presence
                    .get(id)
                    .and_then(|p| p.last_owner_activity_at),
                ..Default::default()
            });
            entry.paused = state.pauses.contains_key(id)
                || entry.agent_pause.is_some()
                || project_control::is_paused_in(projects, id);
        }
    }
    // Absence comes from the same session snapshot as the observations.
    // The writer fence and revision check protect this proof until commit.
    reconcile_abandoned_wakes(state, &mut presence, absent);
    presence
}

pub(super) fn refresh_presence(store: &AskStore) -> anyhow::Result<bool> {
    let proofs = pending().clone();
    let result = store.try_refresh_presence(true, |state, projects, roster| {
        let (revision, records, absent) = with_cutex_session_store(|sessions| {
            let records: Vec<_> = sessions
                .sessions
                .values()
                .filter(|r| {
                    r.agent_enabled
                        && !cutex::agent_management::agent_execution_blocked_in(roster, r)
                })
                .cloned()
                .collect();
            let absent = state
                .presence
                .iter()
                .filter(|(_, p)| p.wake_pending.is_some())
                .filter_map(|(id, _)| {
                    sessions
                        .sessions
                        .get(id)
                        .filter(|record| {
                            record.explicit_launch.is_some()
                                && record.app_server_runtime.is_none()
                                && record.app_server_launch_claim_id.is_none()
                                && record.current_runtime_agent_id.is_none()
                                && record.runtime_pid.is_none()
                        })
                        .map(|_| id.clone())
                })
                .collect();
            (sessions.store_revision.get(), records, absent)
        })?;
        let users = cutex::management::v2::user_input::user_input_repository().ok();
        let observed: Vec<_> = records
            .iter()
            .map(|r| (r.cutex_session_id.clone(), observe_presence(r, users)))
            .collect();
        Ok((
            revision,
            batch(state, projects, &observed, &absent, &proofs),
        ))
    });
    if matches!(result, Ok(true)) {
        acknowledge(&proofs);
    } else {
        RETRY.store(true, Ordering::Release);
    }
    result
}

pub(crate) fn refresh_session_presence(session: &str, proven_generation: Option<u64>) {
    refresh_lifecycle(session, proven_generation, || {});
}

fn refresh_lifecycle(session: &str, proven_generation: Option<u64>, mut observed: impl FnMut()) {
    use std::time::{Duration, Instant};
    let started = Instant::now();
    {
        let mut tickets = pending();
        let proof = tickets
            .get(session)
            .and_then(|p| **p)
            .max(proven_generation);
        tickets.insert(session.to_owned(), Arc::new(proof));
    }
    // Agent Bus has no scheduler. Retry ordinary contention here, after all
    // locks and SQLite transactions from the previous attempt have dropped.
    // Each attempt uses a fresh ticket and a new session and Ask snapshot.
    let budget = Duration::from_millis(900);
    for ms in [0, 5, 15, 40, 100, 200, 400] {
        let delay = Duration::from_millis(ms);
        if !AskStore::can_refresh_presence() || started.elapsed() + delay >= budget {
            break;
        }
        if ms != 0 {
            if cutex::management::v2::session_coordination::thread_holds_lane() {
                break;
            }
            std::thread::sleep(delay);
            if started.elapsed() >= budget {
                break;
            }
        }
        let Some(ticket) = pending().get(session).cloned() else {
            return;
        };
        let result = AskStore::open_default().and_then(|store| {
            store.try_refresh_presence(false, |state, projects, roster| {
                let (revision, record) = with_cutex_session_store(|sessions| {
                    (
                        sessions.store_revision.get(),
                        sessions.sessions.get(session).cloned(),
                    )
                })?;
                let mut entries = BTreeMap::new();
                if let Some(record) = record.filter(|r| {
                    r.agent_enabled
                        && !cutex::agent_management::agent_execution_blocked_in(roster, r)
                }) {
                    let users = cutex::management::v2::user_input::user_input_repository().ok();
                    let observed = observe_presence(&record, users);
                    entries.insert(
                        session.to_owned(),
                        merged(state, projects, session, observed, *ticket),
                    );
                }
                observed();
                Ok((revision, entries))
            })
        });
        match result {
            Ok(true) => {
                acknowledge(&[(session.to_owned(), ticket)].into());
                return;
            }
            Ok(false) => continue,
            Err(error) => {
                RETRY.store(true, Ordering::Release);
                eprintln!("delegation: presence refresh for {session} failed: {error:#}");
                return;
            }
        }
    }
    RETRY.store(true, Ordering::Release);
    if AskStore::can_refresh_presence() {
        eprintln!(
            "delegation: lifecycle presence deferred after bounded retries elapsed_ms={}",
            started.elapsed().as_millis()
        );
    }
}

#[cfg(test)]
pub(super) fn refresh_observed_presence(
    store: &AskStore,
    observed: &[(String, ObservedPresence)],
) -> anyhow::Result<()> {
    anyhow::ensure!(
        store.try_refresh_presence(true, |state, projects, _| {
            let rev = with_cutex_session_store(|s| s.store_revision.get())?;
            Ok((
                rev,
                batch(
                    state,
                    projects,
                    observed,
                    &Default::default(),
                    &Proofs::new(),
                ),
            ))
        })?,
        "deferred presence"
    );
    Ok(())
}

#[cfg(test)]
pub(super) fn refresh_observed_session_presence(
    store: &AskStore,
    id: &str,
    observed: ObservedPresence,
    proven: Option<u64>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        store.try_refresh_presence(false, |state, projects, _| {
            let rev = with_cutex_session_store(|s| s.store_revision.get())?;
            Ok((
                rev,
                [(id.to_owned(), merged(state, projects, id, observed, proven))].into(),
            ))
        })?,
        "deferred presence"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lifecycle_presence_reobserves_after_ask_conflict_without_scheduler() {
        use cutex::session::model::{
            CutexAppServerRuntimeBinding, CutexAppServerTransport, CutexSessionRecord,
        };
        let _home =
            crate::cli_app::test_home::IsolatedTestHome::new_private("presence-bus").unwrap();
        let id = format!("cutex.{}", uuid::Uuid::new_v4());
        let mut record = CutexSessionRecord::new(
            id.clone(),
            Some(uuid::Uuid::new_v4().to_string()),
            cutex::platform::host::current_host_name(),
            std::env::current_dir().unwrap().display().to_string(),
            None,
        )
        .unwrap();
        record.agent_enabled = true;
        record.runtime_generation = 7;
        record.current_runtime_agent_id = Some(uuid::Uuid::new_v4().to_string());
        record.app_server_runtime = Some(CutexAppServerRuntimeBinding {
            transport: CutexAppServerTransport::UnixSocket,
            endpoint: "unix:///tmp/presence-test.sock".into(),
            pid: std::process::id(),
            runtime_dir: "/tmp".into(),
            launched_profile: None,
            launched_profile_id: None,
            launch_profile_source: None,
            linux_scope: false,
            auth_token_path: None,
            diagnostic_journal_path: "/tmp/presence-test.jsonl".into(),
            schema_version: "test".into(),
            schema_sha256: "hash".into(),
            started_at: chrono::Utc::now().to_rfc3339(),
        });
        let path = cutex::session::store::cutex_sessions_path().unwrap();
        cutex::session::store::with_locked_session_rows(&path, |rows| {
            rows.insert_session(&id, record);
            rows.commit()?;
            Ok(())
        })
        .unwrap();
        let store = AskStore::open_default().unwrap();
        let mut observed = 0;
        refresh_lifecycle(&id, Some(7), || {
            assert!(AskStore::can_refresh_presence());
            observed += 1;
            if observed == 1 {
                store
                    .with_state(|s| {
                        s.presence.insert("other".into(), Presence::default());
                    })
                    .unwrap();
            }
        });
        assert_eq!(observed, 2);
        let state = store.snapshot().unwrap();
        assert!(state.presence.contains_key("other"));
        assert!(state.presence[&id].online);
        assert_eq!(state.presence[&id].lifecycle_generation, Some(7));
        assert!(!pending().contains_key(&id));
    }

    #[test]
    fn late_refresh_does_not_retire_newer_lifecycle_proof() {
        let id = uuid::Uuid::new_v4().to_string();
        let old = Arc::new(Some(9));
        let new = Arc::new(Some(9));
        pending().insert(id.clone(), old.clone());
        let copy = [(id.clone(), old)].into();
        pending().insert(id.clone(), new.clone());
        acknowledge(&copy);
        assert!(Arc::ptr_eq(&pending()[&id], &new));
        acknowledge(&[(id.clone(), new)].into());
        assert!(!pending().contains_key(&id));
    }
}

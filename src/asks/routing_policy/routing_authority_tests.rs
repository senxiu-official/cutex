use super::*;

thread_local! {
    static BEFORE_ROUTING_FENCE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = Default::default();
}

pub(super) fn before_routing_fence() {
    let hook = BEFORE_ROUTING_FENCE.with(|slot| slot.take());
    if let Some(hook) = hook {
        hook();
    }
}

#[test]
fn blocking_authority_retries_preparation_but_runs_the_operation_once() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
    roster.with_state(true, |s| Ok((s, (), true))).unwrap();
    let revision = roster.directory_snapshot_shared().unwrap().store_revision;
    BEFORE_ROUTING_FENCE.with(|slot| {
        slot.replace(Some(Box::new(move || {
            assert!(!crate::platform::lock_accounting::thread_holds_file_lock());
            let _authority = roster.lock_mutations().unwrap();
            roster.with_state(true, |s| Ok((s, (), true))).unwrap();
            crate::agent_management::pending_forget::mark("replaced").unwrap();
        })))
    });
    let mut called = 0;
    with_authority(|snapshot| {
        called += 1;
        assert_eq!(snapshot.store_revision, revision + 1);
        assert!(crate::agent_management::pending_forget::contains(
            "replaced"
        ));
        Ok(())
    })
    .unwrap();
    assert_eq!(called, 1);
}

pub(crate) fn churn_routing_directory(remaining: usize, hold_last: bool) {
    if remaining == 0 {
        return;
    }
    BEFORE_ROUTING_FENCE.with(|slot| {
        slot.replace(Some(Box::new(move || {
            assert!(!crate::platform::lock_accounting::thread_holds_file_lock());
            let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
            let _authority = roster.lock_mutations().unwrap();
            roster
                .with_state(true, |mut s| {
                    use crate::agent_management::{CurrentProjectMembership, ProjectId};
                    use crate::role_revision::{CutexSessionId, Rfc3339};
                    let id = CutexSessionId::new("cutex.moving").unwrap();
                    let project = if remaining == 1 { "alpha" } else { "other" };
                    s.current_project_memberships.insert(
                        id.clone(),
                        CurrentProjectMembership {
                            cutex_session_id: id,
                            project_id: Some(ProjectId::new(project).unwrap()),
                            revision: s.store_revision + 1,
                            updated_at: Rfc3339::new("2026-11-25T00:00:00Z").unwrap(),
                        },
                    );
                    Ok((s, (), true))
                })
                .unwrap();
            if remaining == 1 && hold_last {
                let lock = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(roster.root().join("agent-management-v1.lock"))
                    .unwrap();
                fs2::FileExt::lock_exclusive(&lock).unwrap();
                HELD_ROSTER.with(|slot| slot.replace(Some(lock)));
            }
            churn_routing_directory(remaining - 1, hold_last);
        })))
    });
}

thread_local! {
    pub(crate) static HELD_ROSTER: std::cell::RefCell<Option<std::fs::File>> = const { std::cell::RefCell::new(None) };
}

#[test]
fn blocking_authority_bounds_continuous_changes_and_applies_latest_once() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    churn_routing_directory(4, false);
    let mut calls = 0;
    with_authority(|snapshot| {
        calls += 1;
        assert_eq!(snapshot.store_revision, 4);
        assert_eq!(
            snapshot
                .current_project_memberships
                .values()
                .next()
                .unwrap()
                .project_id
                .as_ref()
                .unwrap()
                .as_str(),
            "alpha"
        );
        Ok(())
    })
    .unwrap();
    assert_eq!(calls, 1);
    assert!(BEFORE_ROUTING_FENCE.with(|slot| slot.take()).is_none());
}

#[test]
fn blocking_authority_imports_legacy_roster_without_lock_file() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
    let mut legacy = AgentManagementSnapshot::empty();
    legacy.store_revision = 7;
    std::fs::write(
        roster.root().join("agent-management-v1.json"),
        serde_json::to_vec(&legacy).unwrap(),
    )
    .unwrap();
    assert!(!roster.root().join("agent-management-v1.lock").exists());
    assert_eq!(with_authority(|s| Ok(s.store_revision)).unwrap(), 7);
}

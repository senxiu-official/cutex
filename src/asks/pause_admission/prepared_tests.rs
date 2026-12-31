use super::*;
use crate::agent_management::pending_forget;

thread_local! {
    static BEFORE_AUTHORITY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = Default::default();
}

pub(super) fn before_authority() {
    let hook = BEFORE_AUTHORITY.with(|slot| slot.take());
    if let Some(hook) = hook {
        assert!(!crate::platform::lock_accounting::thread_holds_file_lock());
        hook();
    }
}

fn before(hook: impl FnOnce() + 'static) {
    BEFORE_AUTHORITY.with(|slot| slot.replace(Some(Box::new(hook))));
}

#[test]
fn legacy_roster_without_lock_is_prepared_then_reprobed() {
    if crate::test_support::test_runs_in_private_home(
        "asks::pause_admission::prepared_tests::legacy_roster_without_lock_is_prepared_then_reprobed",
    ) {
        return;
    }
    let roster = AgentManagementStore::open_default().unwrap();
    let mut legacy = AgentManagementSnapshot::empty();
    legacy.store_revision = 12;
    std::fs::write(
        roster.root().join("agent-management-v1.json"),
        serde_json::to_vec(&legacy).unwrap(),
    )
    .unwrap();
    assert_eq!(
        try_with_authority::<()>(|_| panic!("unverified roster")).unwrap(),
        Admission::Deferred
    );
    assert_eq!(
        try_with_authority(|s| Ok(s.store_revision)).unwrap(),
        Admission::Ready(12)
    );
}

#[test]
fn corrupt_legacy_roster_reports_error_instead_of_permanent_contention() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let roster = AgentManagementStore::open_default().unwrap();
    std::fs::write(roster.root().join("agent-management-v1.json"), b"{").unwrap();
    assert!(try_with_authority::<()>(|_| panic!("corrupt roster")).is_err());
}

#[test]
fn directory_replaced_during_preparation_defers_without_entering_callback() {
    if crate::test_support::test_runs_in_private_home(
        "asks::pause_admission::prepared_tests::directory_replaced_during_preparation_defers_without_entering_callback",
    ) {
        return;
    }
    let roster = AgentManagementStore::open_default().unwrap();
    roster.with_state(true, |s| Ok((s, (), true))).unwrap();
    let rev = roster.directory_snapshot_shared().unwrap().store_revision;
    before(move || {
        let _authority = roster.lock_mutations().unwrap();
        roster.with_state(true, |s| Ok((s, (), true))).unwrap();
    });
    assert_eq!(
        try_with_authority::<()>(|_| panic!("old directory must not authorize")).unwrap(),
        Admission::Deferred
    );
    assert_eq!(
        try_with_authority(|s| Ok(s.store_revision)).unwrap(),
        Admission::Ready(rev + 1)
    );
}

#[test]
fn deletion_between_preparation_and_authority_fails_closed_and_rereads() {
    if crate::test_support::test_runs_in_private_home(
        "asks::pause_admission::prepared_tests::deletion_between_preparation_and_authority_fails_closed_and_rereads",
    ) {
        return;
    }
    let id = "cutex.deleted-during-prepare";
    for deleting in [true, false] {
        before(move || {
            if deleting {
                pending_forget::mark(id)
            } else {
                pending_forget::clear(id)
            }
            .unwrap();
        });
        assert_eq!(
            try_with_authority::<()>(|_| panic!("stale deletion marker")).unwrap(),
            Admission::Deferred
        );
        assert_eq!(
            try_with_authority(|_| Ok(pending_forget::pending().contains(id))).unwrap(),
            Admission::Ready(deleting)
        );
    }
}

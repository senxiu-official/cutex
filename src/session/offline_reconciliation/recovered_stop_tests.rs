use super::*;
use crate::session::model::CutexSessionStore;
use crate::session::runtime_stop::{state, RequestedStop, StopState};
use crate::session::store::{
    load_cutex_session_store_from_path, save_cutex_session_store_to_path,
    try_with_session_store_lock,
};
use std::path::PathBuf;

const HOST: &str = "private-host";

fn fixture() -> (PathBuf, String, RuntimeOccurrenceFence) {
    let id = format!("cutex.recovered-{}", uuid::Uuid::new_v4());
    let path = std::env::temp_dir().join(&id).join("sessions.json");
    let mut record = CutexSessionRecord::new(
        id.clone(),
        Some("native".into()),
        HOST.into(),
        "/work".into(),
        None,
    )
    .unwrap();
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    record.runtime_generation = 7;
    let fence = durable_offline_occurrence(&record);
    assert!(fence.is_proven_absent());
    let mut store = CutexSessionStore::default();
    store.sessions.insert(id.clone(), record);
    save_cutex_session_store_to_path(&path, &store).unwrap();
    (path, id, fence)
}

#[test]
fn receipt_drift_is_detected_before_either_session_writer() {
    let _home = crate::config::paths::test_home_env_lock();
    let (path, id, fence) = fixture();
    // The old ordering fails on the busy store writer before it can compare
    // the receipt. A fresh claim must now be rejected before trying that lock.
    try_with_session_store_lock(&path, || {
        let error = finish_recovered_stop_checked::<()>(
            &path,
            &id,
            HOST,
            &fence,
            |_| Ok(()),
            || RequestedStop::begin(&id, 7)?.finish(false),
            |_| panic!("stale receipt reached the Bus"),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("runtime stop receipt changed"),
            "{error:#}"
        );
        Ok(())
    })
    .unwrap()
    .unwrap();
    assert_eq!(state(&id, 7), Some(StopState::Failed));
    std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

#[test]
fn same_generation_launch_claim_before_final_cas_blocks_receipt() {
    let _home = crate::config::paths::test_home_env_lock();
    let (path, id, fence) = fixture();
    let error = finish_recovered_stop_checked::<()>(
        &path,
        &id,
        HOST,
        &fence,
        |_| Ok(()),
        || {
            let mut store = load_cutex_session_store_from_path(&path)?;
            store
                .sessions
                .get_mut(&id)
                .unwrap()
                .app_server_launch_claim_id = Some("new".into());
            save_cutex_session_store_to_path(&path, &store)
        },
        |_| panic!("same-generation launch reached publication"),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("changed during offline proof"),
        "{error:#}"
    );
    assert_eq!(state(&id, 7), None);
    let current = load_cutex_session_store_from_path(&path).unwrap();
    assert_eq!(current.sessions[&id].runtime_generation, 7);
    assert_eq!(
        current.sessions[&id].app_server_launch_claim_id.as_deref(),
        Some("new")
    );
    std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

#[test]
fn recovered_stop_holds_receipt_through_bus_check_and_retries_after_crash() {
    const CHILD: &str = "CUTEX_TEST_RECOVERED_STOP_CHILD";
    let _home = crate::config::paths::test_home_env_lock();
    if let Ok(id) = crate::config::env::var(CHILD) {
        let path = std::env::temp_dir().join(&id).join("sessions.json");
        let store = load_cutex_session_store_from_path(&path).unwrap();
        let fence = durable_offline_occurrence(&store.sessions[&id]);
        finish_recovered_stop_checked::<()>(
            &path,
            &id,
            HOST,
            &fence,
            |_| Ok(()),
            || Ok(()),
            |_| std::process::exit(73),
        )
        .unwrap();
        panic!("did not reach the publication guard");
    }
    let (path, id, fence) = fixture();
    RequestedStop::begin(&id, 7).unwrap().finish(false).unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "session::offline_reconciliation::recovered_stop_tests::recovered_stop_holds_receipt_through_bus_check_and_retries_after_crash"])
        .env_remove(crate::config::env::current_name(CHILD).as_ref())
        .env(CHILD, &id).status().unwrap();
    assert_eq!(status.code(), Some(73));
    assert_eq!(state(&id, 7), Some(StopState::Failed));
    let run = |busy: bool| {
        finish_recovered_stop_checked(
            &path,
            &id,
            HOST,
            &fence,
            |_| Ok(()),
            || Ok(()),
            |_| {
                assert!(RequestedStop::begin(&id, 7).is_err());
                assert!(try_with_session_store_lock(&path, || Ok(()))?.is_none());
                anyhow::ensure!(!busy, "Bus changed");
                Ok(())
            },
        )
    };
    assert!(run(true).is_err());
    assert_eq!(state(&id, 7), Some(StopState::Failed));
    for _ in 0..2 {
        run(false).unwrap();
        assert_eq!(state(&id, 7), Some(StopState::Offline));
        assert_eq!(state(&id, 8), None);
    }
    std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

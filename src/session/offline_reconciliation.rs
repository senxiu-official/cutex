//! Exact-occurrence cleanup after a recorded systemd scope stop timeout.
//! Pin the original session before the physical proof. Never retain a host
//! or session-store lock while querying processes, scopes, sockets or Bus.

use std::path::Path;

use anyhow::{ensure, Context};

use crate::agent_management::RuntimeOccurrenceFence;
use crate::session::model::CutexSessionRecord;
use crate::session::runtime_reconciliation::clear_runtime_fields;
use crate::session::store::PreparedOffline;

pub fn durable_offline_occurrence(record: &CutexSessionRecord) -> RuntimeOccurrenceFence {
    RuntimeOccurrenceFence {
        runtime_generation: record.runtime_generation,
        current_runtime_agent_id: record.current_runtime_agent_id.clone(),
        agent_bus_endpoint_ids: Vec::new(),
        pending_launch_id: record.pending_launch_id.clone(),
        app_server_launch_claim_id: record.app_server_launch_claim_id.clone(),
        alden_session_name: record.alden_session_name.clone(),
        alden_pid: record.alden_pid,
        runtime_pid: record.runtime_pid,
        app_server_pid: record
            .app_server_runtime
            .as_ref()
            .map(|binding| binding.pid),
        app_server_endpoint: record
            .app_server_runtime
            .as_ref()
            .map(|binding| binding.endpoint.clone()),
        app_server_connected: false,
    }
}

pub fn occurrence_pids(fence: &RuntimeOccurrenceFence) -> Vec<u32> {
    let mut pids = [fence.runtime_pid, fence.alden_pid, fence.app_server_pid]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    pids.sort_unstable();
    pids.dedup();
    pids
}

pub fn prove_processes_and_endpoint_absent(
    expected: &RuntimeOccurrenceFence,
) -> anyhow::Result<()> {
    for pid in occurrence_pids(expected) {
        ensure!(
            pid != 0 && pid <= i32::MAX as u32,
            "invalid original runtime PID"
        );
        ensure!(
            !crate::platform::process::process_is_running(pid),
            "original runtime PID is live or reused: {pid}"
        );
    }
    if let Some(endpoint) = expected.app_server_endpoint.as_deref() {
        #[cfg(unix)]
        {
            let path = endpoint
                .strip_prefix("unix://")
                .context("original app-server transport is not a Unix socket")?;
            ensure!(
                Path::new(path).is_absolute(),
                "original app-server socket is not absolute"
            );
            match std::os::unix::net::UnixStream::connect(path) {
                Ok(_) => anyhow::bail!("original app-server endpoint is reachable"),
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                    ) => {}
                Err(error) => {
                    return Err(error)
                        .context("original app-server endpoint observation unavailable")
                }
            }
        }
        #[cfg(not(unix))]
        anyhow::bail!("systemd timeout endpoint proof is unsupported: {endpoint}");
    }
    Ok(())
}

/// Legacy recovery is limited to an unchanged binding that predates the
/// original offline action and exactly covers its successful PID receipt.
pub fn legacy_timeout_occurrence(
    record: &CutexSessionRecord,
    action_started_at: &str,
    receipt_pids: &[u32],
) -> anyhow::Result<RuntimeOccurrenceFence> {
    let binding = record
        .app_server_runtime
        .as_ref()
        .context("legacy timeout has no original app-server binding")?;
    let binding_started = chrono::DateTime::parse_from_rfc3339(&binding.started_at)?;
    let action_started = chrono::DateTime::parse_from_rfc3339(action_started_at)?;
    ensure!(
        binding_started < action_started,
        "runtime binding was created after the original offline action"
    );
    let fence = durable_offline_occurrence(record);
    let mut expected_pids = receipt_pids.to_vec();
    expected_pids.sort_unstable();
    ensure!(
        occurrence_pids(&fence) == expected_pids,
        "runtime PIDs differ from the original offline receipt"
    );
    ensure!(
        record.runtime_generation != 0,
        "legacy runtime generation is unavailable"
    );
    Ok(fence)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::session::model::CutexSessionStore;
    use crate::session::store::{
        load_cutex_session_store_from_path, save_cutex_session_store_to_path,
    };

    #[test]
    fn dead_child_cleanup_is_exact_hidden_and_idempotent() {
        let root = std::env::temp_dir().join(format!("cutex-stop-proof-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let path = root.join("sessions.json");
        let mut child = std::process::Command::new("sleep")
            .arg("60")
            .spawn()
            .unwrap();
        let mut record = CutexSessionRecord::new(
            "cutex.hidden".into(),
            Some("native".into()),
            "private-host".into(),
            root.to_string_lossy().into(),
            None,
        )
        .unwrap();
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        record.runtime_generation = 7;
        record.runtime_pid = Some(child.id());
        record.exposed_to_backend = false;
        let expected = durable_offline_occurrence(&record);
        let mut store = CutexSessionStore::default();
        store
            .sessions
            .insert(record.cutex_session_id.clone(), record.clone());
        save_cutex_session_store_to_path(&path, &store).unwrap();
        let bytes = crate::session::store::session_store_json_bytes(&path).unwrap();
        let run = || {
            reconcile_offline_occurrence(&path, "cutex.hidden", "private-host", &expected, |_| {
                prove_processes_and_endpoint_absent(&expected)
            })
        };
        assert!(run().unwrap_err().to_string().contains("live or reused"));
        assert_eq!(crate::session::store::session_store_json_bytes(&path).unwrap(), bytes);
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(run().unwrap().is_proven_absent());
        let committed = crate::session::store::session_store_json_bytes(&path).unwrap();
        assert!(run().unwrap().is_proven_absent());
        assert_eq!(crate::session::store::session_store_json_bytes(&path).unwrap(), committed);
        let after = load_cutex_session_store_from_path(&path).unwrap();
        let mut wanted = record;
        wanted.runtime_pid = None;
        wanted.updated_at = after.sessions["cutex.hidden"].updated_at.clone();
        assert_eq!(after.sessions["cutex.hidden"], wanted);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn scope_unknown_generation_drift_foreign_and_retired_are_no_write() {
        let root = std::env::temp_dir().join(format!("cutex-stop-fences-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let path = root.join("sessions.json");
        let mut record = CutexSessionRecord::new(
            "cutex.hidden".into(),
            Some("native".into()),
            "private-host".into(),
            root.to_string_lossy().into(),
            None,
        )
        .unwrap();
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        record.runtime_generation = 7;
        record.runtime_pid = Some(std::process::id());
        let expected = durable_offline_occurrence(&record);
        let mut store = CutexSessionStore::default();
        store
            .sessions
            .insert(record.cutex_session_id.clone(), record);
        save_cutex_session_store_to_path(&path, &store).unwrap();
        let bytes = crate::session::store::session_store_json_bytes(&path).unwrap();
        assert!(reconcile_offline_occurrence(
            &path,
            "cutex.hidden",
            "private-host",
            &expected,
            |_| anyhow::bail!("scope observation unavailable")
        )
        .is_err());
        assert!(reconcile_offline_occurrence(
            &path,
            "cutex.hidden",
            "other-host",
            &expected,
            |_| panic!("foreign effect")
        )
        .is_err());
        let mut missing_generation = expected.clone();
        missing_generation.runtime_generation = 0;
        let mut unversioned = store.sessions["cutex.hidden"].clone();
        unversioned.runtime_generation = 0;
        assert!(validate_occurrence(
            &unversioned, "cutex.hidden", "private-host", &missing_generation,
        ).is_err());
        let mut changed = expected.clone();
        changed.runtime_generation += 1;
        assert!(reconcile_offline_occurrence(
            &path,
            "cutex.hidden",
            "private-host",
            &changed,
            |_| panic!("changed occurrence effect")
        )
        .is_err());
        assert_eq!(crate::session::store::session_store_json_bytes(&path).unwrap(), bytes);
        let record = store.sessions.get_mut("cutex.hidden").unwrap();
        record.retired_at = Some("2026-09-01T00:00:00Z".into());
        record.archive_state = crate::session::model::CutexSessionArchiveState::Retired;
        save_cutex_session_store_to_path(&path, &store).unwrap();
        let retired = crate::session::store::session_store_json_bytes(&path).unwrap();
        assert!(reconcile_offline_occurrence(
            &path,
            "cutex.hidden",
            "private-host",
            &expected,
            |_| panic!("retired effect")
        )
        .is_err());
        assert_eq!(crate::session::store::session_store_json_bytes(&path).unwrap(), retired);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn offline_probe_releases_session_store_and_rejects_a_same_generation_change() {
        let root = std::env::temp_dir().join(format!("cutex-stop-drift-{}", uuid::Uuid::new_v4()));
        let path = root.join("sessions.json");
        let id = "cutex.hidden";
        let mut record = CutexSessionRecord::new(
            id.into(), Some("native".into()), "private-host".into(),
            root.to_string_lossy().into(), None,
        ).unwrap();
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        record.runtime_generation = 7;
        record.runtime_pid = Some(123);
        let expected = durable_offline_occurrence(&record);
        let mut store = CutexSessionStore::default();
        store.sessions.insert(id.into(), record);
        save_cutex_session_store_to_path(&path, &store).unwrap();
        let result = reconcile_offline_occurrence(&path, id, "private-host", &expected, |_| {
            assert!(crate::session::store::try_with_session_store_lock(&path, || Ok(()))?.is_some());
            store.sessions.get_mut(id).unwrap().pending_launch_id = Some("new-claim".into());
            save_cutex_session_store_to_path(&path, &store)?;
            Ok(())
        });
        assert!(result.unwrap_err().to_string().contains("changed during offline proof"));
        let row = crate::session::store::shared_session_row_at(&path, id).unwrap().unwrap();
        assert_eq!(row.runtime_pid, Some(123));
        assert_eq!(row.pending_launch_id.as_deref(), Some("new-claim"));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn reachable_socket_and_reused_pid_never_prove_absence() {
        let root = crate::test_support::short_socket_test_directory();
        let socket = root.join("runtime.sock");
        let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        let record = CutexSessionRecord::new(
            "cutex.hidden".into(),
            Some("native".into()),
            "private-host".into(),
            root.to_string_lossy().into(),
            None,
        )
        .unwrap();
        let mut expected = durable_offline_occurrence(&record);
        expected.app_server_endpoint = Some(format!("unix://{}", socket.display()));
        assert!(prove_processes_and_endpoint_absent(&expected)
            .unwrap_err()
            .to_string()
            .contains("reachable"));
        drop(listener);
        assert!(prove_processes_and_endpoint_absent(&expected).is_ok());
        expected.runtime_pid = Some(std::process::id());
        assert!(prove_processes_and_endpoint_absent(&expected)
            .unwrap_err()
            .to_string()
            .contains("live or reused"));
        expected.runtime_pid = None;
        expected.app_server_endpoint = Some("unsupported://endpoint".into());
        assert!(prove_processes_and_endpoint_absent(&expected).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
fn reconcile_offline_occurrence(
    path: &Path,
    id: &str,
    local_host: &str,
    expected: &RuntimeOccurrenceFence,
    prove_absent: impl FnOnce(&CutexSessionRecord) -> anyhow::Result<()>,
) -> anyhow::Result<RuntimeOccurrenceFence> {
    reconcile_offline_occurrence_checked(path, id, local_host, expected, prove_absent, || Ok(()), |_| Ok(()))
}

fn validate_occurrence(
    current: &CutexSessionRecord,
    id: &str,
    local_host: &str,
    expected: &RuntimeOccurrenceFence,
) -> anyhow::Result<bool> {
    ensure!(expected.runtime_generation > 0, "offline occurrence generation is unavailable");
    ensure!(
        current.cutex_session_id == id && current.host_id == local_host && !current.is_retired(),
        "offline target host or lifecycle changed"
    );
    ensure!(
        current.registration_class == crate::agent_bus::model::AgentRegistrationClass::Persistent,
        "offline target is not a persistent managed Agent"
    );
    let actual = durable_offline_occurrence(current);
    let already_cleared = actual.is_proven_absent()
        && actual.runtime_generation == expected.runtime_generation
        && actual.alden_session_name == expected.alden_session_name;
    ensure!(
        actual == *expected || already_cleared,
        "offline runtime occurrence changed"
    );
    Ok(already_cleared)
}

/// The caller has durably recorded the exact original occurrence. Re-check
/// that action after the host fence is back and before acquiring SessionStore.
/// A busy writer or any intervening target-row revision invalidates this proof.
pub fn reconcile_offline_occurrence_checked<G>(
    path: &Path,
    id: &str,
    local_host: &str,
    expected: &RuntimeOccurrenceFence,
    prove_absent: impl FnOnce(&CutexSessionRecord) -> anyhow::Result<()>,
    revalidate: impl FnOnce() -> anyhow::Result<()>,
    registration: impl FnOnce(&CutexSessionRecord) -> anyhow::Result<G>,
) -> anyhow::Result<RuntimeOccurrenceFence> {
    let (prepared, replacement) = prepare_offline_proof(path, id, local_host, expected, |current, cleared| {
        prove_absent(current)?;
        // Legacy provider-family recovery in clear_runtime_fields can load
        // profiles. Prepare the replacement outside both locks as well.
        let replacement = (!cleared).then(|| {
            let mut updated = current.clone();
            clear_runtime_fields(&mut updated, true);
            updated
        });
        Ok(replacement)
    }, revalidate)?;
    let fence = durable_offline_occurrence(replacement.as_ref().unwrap_or(&prepared.current));
    prepared.try_commit(replacement, registration)?;
    Ok(fence)
}

/// The original stop already cleared this occurrence. Only publish its
/// terminal receipt. A launch claim can change the row before registration
/// without changing the generation, so the rename still needs both fences.
pub fn finish_recovered_stop_checked<G>(
    path: &Path,
    id: &str,
    local_host: &str,
    expected: &RuntimeOccurrenceFence,
    prove_absent: impl FnOnce(&CutexSessionRecord) -> anyhow::Result<()>,
    revalidate: impl FnOnce() -> anyhow::Result<()>,
    registration: impl FnOnce(&CutexSessionRecord) -> anyhow::Result<G>,
) -> anyhow::Result<()> {
    ensure!(expected.is_proven_absent(), "recovered stop requires proven absence");
    let (prepared, receipt) = prepare_offline_proof(path, id, local_host, expected, |current, cleared| {
        ensure!(cleared, "offline occurrence is not cleared");
        let receipt = super::runtime_stop::RecoveredStop::prepare(id, expected.runtime_generation)?;
        prove_absent(current)?;
        Ok(receipt)
    }, revalidate)?;
    // Do not carry the receipt lock across host-fence reacquisition. No
    // blocking lock acquisition follows this point. Keep the reservation in
    // this frame so cleanup on rejection also runs outside the store locks.
    let mut reserved = receipt.reserve()?;
    prepared.try_commit(None, |fresh| reserved.publish_if(|| registration(fresh)))
}

fn prepare_offline_proof<T>(
    path: &Path,
    id: &str,
    local_host: &str,
    expected: &RuntimeOccurrenceFence,
    prove: impl FnOnce(&CutexSessionRecord, bool) -> anyhow::Result<T>,
    revalidate: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Result<(PreparedOffline, T)> {
    use crate::agent_management::{host_fence_registered, outside_host_fence};
    let fenced = host_fence_registered();
    let proof = outside_host_fence("offline scope absence proof", || -> anyhow::Result<_> {
        let prepared = PreparedOffline::read(path, id)?;
        let current = &prepared.current;
        let cleared = validate_occurrence(current, id, local_host, expected)?;
        let value = prove(current, cleared)?;
        Ok((prepared, value))
    })??;
    ensure!(!fenced || host_fence_registered(), "offline host fence was not reacquired");
    revalidate()?;
    Ok(proof)
}

#[cfg(all(test, unix))]
mod recovered_stop_tests;

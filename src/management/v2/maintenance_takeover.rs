use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use crate::maintenance::{takeover_restore_request_id, ConfirmedStop, DaemonRuntimeRecovery, Operation};
use crate::management::server::ManagementRuntimeStatusLoader;
use crate::session::{runtime_stop, store::shared_session_row};

const RESTORE_LIMIT: Duration = Duration::from_secs(120);
const ONLINE_TIMEOUT: Duration = Duration::from_secs(20);

pub(super) struct LocalManagement {
    url: String,
    root_token: String,
}

impl LocalManagement {
    pub(super) fn new(socket: Option<SocketAddr>, root_token: Option<String>) -> Result<Self, &'static str> {
        let socket = socket.filter(|socket| socket.ip().is_loopback() && socket.port() != 0)
            .ok_or("no configured loopback Management listener")?;
        let root_token = root_token.filter(|token| !token.trim().is_empty())
            .ok_or("no agent management admin token")?;
        Ok(Self { url: format!("http://{socket}"), root_token })
    }

    fn request(&self, method: &str, path: &str, body: Option<&[u8]>, timeout: Duration) -> anyhow::Result<Value> {
        crate::management::remote::management_http_json_with_timeout(
            &self.url, method, path, Some(&self.root_token), body, timeout,
        )
    }

    pub(super) fn healthy(&self, operation: &Operation, running: &str) -> bool {
        self.request("GET", "/v2/host", None, Duration::from_secs(3)).is_ok_and(|host| {
            host["schema"] == "cutex/host/v1" && host["hostId"] == operation.host_id
                && host["cutexBuild"]["commit"] == running
                && host["instanceId"] == crate::management::instance::instance_id()
        }) && crate::config::store::load_codez_config_checked().is_ok_and(|config| {
            !config.agent_bus_enabled || crate::agent_bus::client::agent_bus_healthy(
                crate::agent_bus::service::agent_bus_port(&config), config.agent_bus_token.as_deref(),
            )
        })
    }

    pub(super) fn restore(&self, operation: &Operation, load_status: ManagementRuntimeStatusLoader) -> DaemonRuntimeRecovery {
        let deadline = Instant::now() + RESTORE_LIMIT;
        let rows: Vec<_> = operation.confirmed_stops.iter().collect();
        let next = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            let workers: Vec<_> = (0..rows.len().min(4)).map(|_| scope.spawn(|| {
                let mut result = DaemonRuntimeRecovery::default();
                while let Some(&(session, stop)) = rows.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let outcome = self.restore_one(operation, session, stop, load_status, deadline);
                    match outcome {
                        Ok(RestoreOutcome::Online) => result.online += 1,
                        Ok(RestoreOutcome::IntentChanged) => result.intent_changed += 1,
                        Ok(RestoreOutcome::Unavailable) => result.unavailable += 1,
                        Err(error) => {
                            eprintln!("maintenance runtime recovery for {session}: {error:#}");
                            result.unavailable += 1;
                        }
                    }
                }
                result
            })).collect();
            let mut total = DaemonRuntimeRecovery {
                unavailable: operation.restoration_cohort.len().saturating_sub(rows.len()),
                ..DaemonRuntimeRecovery::default()
            };
            for worker in workers {
                let partial = worker.join().expect("scoped maintenance runtime recovery worker");
                total.online += partial.online;
                total.intent_changed += partial.intent_changed;
                total.unavailable += partial.unavailable;
            }
            total
        })
    }

    fn restore_one(
        &self,
        operation: &Operation,
        session: &str,
        stop: &ConfirmedStop,
        load_status: ManagementRuntimeStatusLoader,
        deadline: Instant,
    ) -> anyhow::Result<RestoreOutcome> {
        if Instant::now() >= deadline {
            return Ok(RestoreOutcome::Unavailable);
        }
        let Some(row) = shared_session_row(session)? else { return Ok(RestoreOutcome::IntentChanged); };
        if crate::agent_management::agent_execution_blocked(&row) {
            return Ok(RestoreOutcome::IntentChanged);
        }
        if runtime_ready(session, &row, stop, load_status)? {
            return Ok(RestoreOutcome::Online);
        }
        if row.runtime_generation != stop.generation || row.updated_at != stop.updated_at
            || runtime_stop::state(session, stop.generation) != Some(runtime_stop::StopState::Offline)
        {
            return Ok(RestoreOutcome::IntentChanged);
        }
        let escaped = url::form_urlencoded::byte_serialize(session.as_bytes()).collect::<String>();
        let request = json!({
            "requestId": takeover_restore_request_id(operation.operation_id, session, stop.generation),
            "method": "cutex/runtime/online",
            "params": {
                "expectedRuntimeGeneration": stop.generation,
                "expectedRuntimeUpdatedAt": stop.updated_at,
                "reason": crate::agent_bus::operation_notices::UPGRADE_MAINTENANCE_REASON,
                "openVisibleTerminal": false,
            },
        });
        let attempt_deadline = deadline.min(Instant::now() + ONLINE_TIMEOUT);
        let timeout = attempt_deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Ok(RestoreOutcome::Unavailable);
        }
        let request = self.request("POST", &format!("/v2/sessions/{escaped}/cutex/requests"),
            Some(&serde_json::to_vec(&request)?), timeout);
        // A transport timeout can mean the start was accepted. Observe the
        // current binding and never submit another start in this pass.
        loop {
            if let Some(row) = shared_session_row(session)? {
                if runtime_ready(session, &row, stop, load_status)? {
                    return Ok(RestoreOutcome::Online);
                }
            }
            let remaining = attempt_deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return request.map(|_| RestoreOutcome::Unavailable);
            }
            std::thread::sleep(remaining.min(Duration::from_millis(500)));
        }
    }
}

enum RestoreOutcome {
    Online,
    IntentChanged,
    Unavailable,
}

fn runtime_ready(
    session: &str, row: &crate::session::model::CutexSessionRecord, stop: &ConfirmedStop,
    load_status: ManagementRuntimeStatusLoader,
) -> anyhow::Result<bool> {
    Ok(load_status(session)?.is_some_and(|status| {
        status.connected && status.cutex_session_id == session && status.runtime_generation == row.runtime_generation
            && row.runtime_generation > stop.generation && row.app_server_thread_id() == Some(status.thread_id.as_str())
            && status.resume_snapshot_observed_at.is_some()
    }))
}

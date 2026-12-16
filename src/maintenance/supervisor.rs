//! Stdio bridge for the detached, owner-started release kit. Its lifetime
//! follows that kit, independent of the daemon processes being upgraded.
use std::{
    io::{self, BufRead, Read, Write},
    sync::mpsc,
    time::Duration,
};

use anyhow::{ensure, Context};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use super::{Blocker, Checkpoint, Error, Plan, Session, Store, SupervisorLease};

const MAX_FRAME: usize = 8 * 1024 * 1024;
const OPEN_SCHEMA: &str = "cutex/maintenance-kit/v1";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Open {
    schema: String,
    authorization: String,
    plan: Plan,
    #[serde(default)]
    resume_only: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", tag = "method", deny_unknown_fields)]
enum Request {
    Inspect,
    BeginHostMutation,
    EndHostMutation,
    #[serde(rename_all = "camelCase")]
    Observe {
        operation_id: Uuid,
        expected_revision: u64,
        sessions: Vec<Session>,
        blockers: Vec<Blocker>,
    },
    #[serde(rename_all = "camelCase")]
    Checkpoint {
        operation_id: Uuid,
        expected_revision: u64,
        evidence: Evidence,
    },
    #[serde(rename_all = "camelCase")]
    AcknowledgeInterrupt {
        operation_id: Uuid,
        expected_revision: u64,
        request_id: String,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind", deny_unknown_fields)]
enum Evidence {
    AdmissionClosed,
    #[serde(rename_all = "camelCase")]
    SnapshotFence {
        inventory_complete: bool,
        active_turns: usize,
        writers_stopped: bool,
    },
    BeforeApply,
    CandidateApplied,
    #[serde(rename_all = "camelCase")]
    CandidateHealthy {
        backend: String,
    },
    EnterRelease,
    BacklogResolved,
    Recover,
    #[serde(rename_all = "camelCase")]
    PredecessorHealthy {
        backend: String,
    },
    CancelledBeforeCutover,
}

impl Evidence {
    fn verified(self, plan: &Plan) -> anyhow::Result<Checkpoint> {
        Ok(match self {
            Self::AdmissionClosed => Checkpoint::AdmissionClosed,
            Self::SnapshotFence {
                inventory_complete,
                active_turns,
                writers_stopped,
            } => {
                // SupervisorLease also locks the actual dispatch reservation
                // before recording this transition.
                Checkpoint::SnapshotFence {
                    inventory_complete,
                    active_turns,
                    writers_stopped,
                    in_flight_dispatches: 0,
                }
            }
            Self::BeforeApply => Checkpoint::BeforeApply,
            Self::CandidateApplied => Checkpoint::CandidateApplied,
            Self::CandidateHealthy { backend } => {
                ensure!(
                    backend == plan.to_backend,
                    "candidate build did not match the approved plan"
                );
                Checkpoint::Healthy
            }
            Self::EnterRelease => Checkpoint::EnterRelease,
            Self::BacklogResolved => Checkpoint::BacklogResolved,
            Self::Recover => Checkpoint::Recover,
            Self::PredecessorHealthy { backend } => {
                ensure!(
                    backend == plan.from_backend,
                    "predecessor build did not match the approved plan"
                );
                Checkpoint::PredecessorHealthy
            }
            Self::CancelledBeforeCutover => Checkpoint::CancelledBeforeCutover,
        })
    }
}

fn read_frame(reader: &mut impl BufRead) -> anyhow::Result<Option<Vec<u8>>> {
    let mut bytes = Vec::new();
    let len = reader
        .take((MAX_FRAME + 1) as u64)
        .read_until(b'\n', &mut bytes)?;
    if len == 0 {
        return Ok(None);
    }
    ensure!(
        len <= MAX_FRAME && bytes.last() == Some(&b'\n'),
        "invalid kit frame"
    );
    Ok(Some(bytes))
}

fn frame(writer: &mut impl Write, value: &Value) -> anyhow::Result<()> {
    serde_json::to_writer(&mut *writer, value)?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(())
}

fn authenticate(open: &Open) -> anyhow::Result<()> {
    ensure!(
        open.schema == OPEN_SCHEMA,
        "maintenance kit schema mismatch"
    );
    let credential = crate::config::store::load_codez_config_checked()?
        .management_api_token
        .filter(|token| !token.as_str().trim().is_empty())
        .context("maintenance kit requires an owner credential")?;
    use sha2::{Digest, Sha256};
    let expected = Sha256::digest(credential.as_str().as_bytes());
    let supplied = Sha256::digest(open.authorization.as_bytes());
    ensure!(
        crate::agent_bus::agent_auth::constant_time_eq(&expected, &supplied),
        "maintenance kit authorization failed"
    );
    let full_sha = |sha: &str| sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit());
    ensure!(
        crate::upgrade::layout::valid_label(&open.plan.plan_id)
            && full_sha(&open.plan.from_backend)
            && full_sha(&open.plan.to_backend)
            && open.plan.from_backend != open.plan.to_backend,
        "invalid maintenance kit plan identity"
    );
    Ok(())
}

fn execute(
    store: &Store,
    lease: &SupervisorLease<'_>,
    plan: &Plan,
    request: Request,
    host_mutation: &mut Option<std::fs::File>,
) -> anyhow::Result<Value> {
    let now = Utc::now();
    let state = store.read()?;
    let operation = state.operation.as_ref().filter(|op| op.plan == *plan);
    if matches!(request, Request::Inspect) {
        let dispatches_drained = store.try_dispatch_lock(true)?.is_some();
        return Ok(json!({
            "operation": operation.map(|op| op.view(true, true, true)),
            "commands": operation.map(|op| op.pending_commands()).unwrap_or_default(),
            "cohort": operation.map(|op| &op.restoration_cohort),
            "dispatchesDrained": dispatches_drained,
        }));
    }
    if matches!(request, Request::EndHostMutation) {
        host_mutation.take();
        return Ok(json!(null));
    }
    if matches!(request, Request::BeginHostMutation) {
        let lock = store.try_kit_writes()?.context("maintenance host mutation is busy")?;
        let current = store.read()?.operation.filter(|op| op.plan == *plan)
            .context("maintenance operation does not match this kit")?;
        if current.owner_forcing_release() || matches!(current.phase, super::Phase::Releasing) || current.phase.terminal() {
            return Err(Error::new(409, "maintenance_owner_release_requested", "maintenance is releasing the running backend").into());
        }
        *host_mutation = Some(lock);
        return Ok(json!(null));
    }
    let operation = operation.context("maintenance operation does not match this kit")?;
    let (id, revision) = match &request {
        Request::Inspect | Request::BeginHostMutation | Request::EndHostMutation => unreachable!(),
        Request::Observe {
            operation_id,
            expected_revision,
            ..
        }
        | Request::Checkpoint {
            operation_id,
            expected_revision,
            ..
        }
        | Request::AcknowledgeInterrupt {
            operation_id,
            expected_revision,
            ..
        } => (*operation_id, *expected_revision),
    };
    ensure!(
        operation.operation_id == id,
        "maintenance operation does not match this kit"
    );
    match request {
        Request::Inspect | Request::BeginHostMutation | Request::EndHostMutation => unreachable!(),
        Request::Observe {
            sessions, blockers, ..
        } => {
            lease.observe(id, revision, sessions, blockers, now)?;
        }
        Request::Checkpoint { evidence, .. } => {
            if operation.owner_forcing_release() && host_mutation.is_none() {
                return Err(Error::new(409, "maintenance_owner_release_requested", "the owner selected the running backend").into());
            }
            if matches!(evidence, Evidence::BacklogResolved) {
                use super::ReleaseScan::*;
                let config = crate::config::store::load_codez_config_checked()?;
                let mut required = vec![Delegations, QuotaContinuations];
                if config.agent_bus_enabled {
                    required.extend([Bus, Alarms, Schedules, OperationNotices, QuotaNotices]);
                }
                if required
                    .iter()
                    .any(|scanner| !operation.release_scans.contains(scanner))
                {
                    return Err(Error::new(
                        409,
                        "maintenance_release_scan_pending",
                        "waiting for durable delivery sources to inspect their backlog",
                    )
                    .into());
                }
            }
            lease.checkpoint(id, revision, evidence.verified(plan)?, now)?;
        }
        Request::AcknowledgeInterrupt { request_id, .. } => {
            store.update(|state| state.acknowledge_interrupt(id, revision, &request_id))?;
        }
    }
    let operation = store
        .read()?
        .operation
        .context("maintenance operation disappeared")?;
    Ok(json!({"operationId": id, "revision": operation.revision, "phase": operation.phase}))
}

/// Called only from the owner-side kit after release verification. The bearer
/// travels over its child stdin, separate from argv, environment and stderr.
pub fn serve_kit() -> anyhow::Result<()> {
    for key in [
        "CUTEX_AGENT_ID",
        "CUTEX_RUNTIME_AGENT_ID",
        "CUTEX_MCP_THREAD_ID",
        "CUTEX_AGENT_BUS_TOKEN",
    ] {
        ensure!(
            std::env::var_os(key).is_none(),
            "maintenance kit requires an owner process"
        );
    }
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    let opening: Open =
        serde_json::from_slice(&read_frame(&mut input)?.context("missing kit authorization")?)
            .map_err(|_| anyhow::anyhow!("invalid kit authorization frame"))?;
    authenticate(&opening)?;
    let store = Store::configured()?
        .context("maintenance root must be provisioned before running the kit")?;
    let lease = store
        .supervise()?
        .context("another maintenance kit holds the host lease")?;
    let plan = opening.plan;
    let plans = if opening.resume_only {
        ensure!(
            store.read()?.operation.is_some_and(|op| op.plan == plan
                && (!op.phase.terminal() || op.phase == super::Phase::Completed)),
            "maintenance kit could not find the exact recovery operation"
        );
        &[]
    } else {
        std::slice::from_ref(&plan)
    };
    lease.publish(Utc::now(), plans)?;
    frame(&mut output, &json!({"ok": true, "schema": OPEN_SCHEMA}))?;
    std::thread::scope(|scope| -> anyhow::Result<()> {
        let (stop, stopped) = mpsc::channel::<()>();
        let lease_for_heartbeat = &lease;
        scope.spawn(move || {
            const HEARTBEAT: Duration = Duration::from_secs(2);
            let mut delay = HEARTBEAT;
            while stopped.recv_timeout(delay) == Err(mpsc::RecvTimeoutError::Timeout) {
                match lease_for_heartbeat.publish(Utc::now(), plans) {
                    Ok(()) => delay = HEARTBEAT,
                    Err(error) => {
                        eprintln!("maintenance kit heartbeat will retry: {error:#}");
                        delay = (delay * 2).min(Duration::from_secs(10));
                    }
                }
            }
        });
        let result = (|| -> anyhow::Result<()> {
            let mut host_mutation = None;
            while let Some(bytes) = read_frame(&mut input)? {
                let response = match serde_json::from_slice(&bytes) {
                    Ok(request) => execute(&store, &lease, &plan, request, &mut host_mutation),
                    Err(_) => {
                        Err(
                            Error::new(400, "invalid_request", "invalid maintenance kit request")
                                .into(),
                        )
                    }
                };
                let reply = match response {
                    Ok(value) => json!({"ok": true, "result": value}),
                    Err(error) => json!({"ok": false, "code": error.downcast_ref::<Error>()
                        .map_or("maintenance_kit_evidence_refused", |e| e.code)}),
                };
                frame(&mut output, &reply)?;
            }
            Ok(())
        })();
        drop(stop);
        result
    })
}

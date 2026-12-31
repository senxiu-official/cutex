use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub(crate) type Timestamp = DateTime<Utc>;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Phase {
    Preparing,
    Draining,
    Snapshotting,
    Applying,
    Verifying,
    Restoring,
    Releasing,
    Recovering,
    Completed,
    RolledBack,
    Cancelled,
    ReleasedUnverified,
}

impl Phase {
    pub(crate) fn terminal(self) -> bool {
        matches!(self, Self::Completed | Self::RolledBack | Self::Cancelled | Self::ReleasedUnverified)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Mode {
    BackendOnly,
    RuntimeUpgrade,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Plan {
    pub plan_id: String,
    pub from_version: String,
    pub to_version: String,
    pub from_backend: String,
    pub to_backend: String,
    pub mode: Mode,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub(crate) enum Permission {
    #[serde(rename = "maintenance.start")]
    Start,
    #[serde(rename = "maintenance.interrupt")]
    Interrupt,
    #[serde(rename = "maintenance.cancel")]
    Cancel,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum ActorKind {
    Owner,
    Session,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Actor {
    pub kind: ActorKind,
    pub id: String,
    pub display_name: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Grant {
    pub host_id: String,
    pub session_id: String,
    pub revision: u64,
    pub permissions: BTreeSet<Permission>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct GrantChange {
    pub expected_revision: u64,
    pub permissions: BTreeSet<Permission>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct StartOperation {
    pub request_id: String,
    pub plan_id: String,
    pub expected_backend: String,
    pub mode: Mode,
    pub deadline: Option<Timestamp>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Target {
    pub session_id: String,
    pub generation: u64,
    pub turn_id: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Action {
    ExtendWait,
    InterruptAgent,
    Cancel,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Command {
    pub request_id: String,
    pub expected_revision: u64,
    pub action: Action,
    pub deadline: Option<Timestamp>,
    pub target: Option<Target>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Receipt {
    pub request_id: String,
    pub operation_id: Uuid,
    pub revision: u64,
    pub phase: Phase,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum RollbackState {
    #[default]
    None,
    Available,
    Requested,
    Restoring,
    Restored,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum SessionStatus {
    WaitingForTurn,
    Held,
    Restoring,
    Ready,
    Unavailable,
    Offline,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Delivery {
    pub released: u64,
    pub pending: u64,
    pub expired: u64,
    pub transferred: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub ordinary_pending: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub publication_failed: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub quarantined: u64,
}

fn is_zero(value: &u64) -> bool { *value == 0 }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Session {
    pub session_id: String,
    pub name: String,
    pub runtime: String,
    pub generation: Option<u64>,
    pub turn_id: Option<String>,
    pub status: SessionStatus,
    pub blocking_reason: Option<String>,
    pub blocked_since: Option<Timestamp>,
    pub next_deadline: Option<Timestamp>,
    pub last_evidence_at: Option<Timestamp>,
    pub delivery: Delivery,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Blocker {
    pub kind: String,
    pub reason_code: String,
    pub first_seen_at: Timestamp,
    pub last_evidence_at: Timestamp,
    #[serde(flatten)]
    pub detail: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Operation {
    pub operation_id: Uuid,
    pub host_id: String,
    pub revision: u64,
    pub phase: Phase,
    #[serde(flatten)]
    pub plan: Plan,
    pub actor: Actor,
    pub started_at: Timestamp,
    pub deadline: Timestamp,
    pub readiness_deadline: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_started_at: Option<Timestamp>,
    pub finished_at: Option<Timestamp>,
    pub rollback_state: RollbackState,
    pub sessions: Vec<Session>,
    pub blockers: Vec<Blocker>,
    #[serde(default)]
    pub(crate) restoration_cohort: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) confirmed_stops: BTreeMap<String, ConfirmedStop>,
    #[serde(default)]
    pub(crate) release_scans: BTreeSet<ReleaseScan>,
    #[serde(default)]
    pending_commands: Vec<Command>,
    #[serde(default)]
    interrupts: BTreeMap<String, InterruptState>,
    #[serde(default)]
    interrupt_audit: BTreeMap<String, InterruptAudit>,
    #[serde(default)]
    cancelled_before_cutover: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) emergency_release: Option<EmergencyRelease>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) owner_release_wait_deadline: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) owner_release_wait_timed_out: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    daemon_release: Option<DaemonRelease>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    daemon_runtime_recovery: Option<DaemonRuntimeRecovery>,
    #[serde(default)]
    notices: BTreeSet<NoticeStage>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ConfirmedStop {
    pub(crate) generation: u64,
    pub(crate) updated_at: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DaemonRuntimeRecovery {
    pub(crate) online: usize,
    pub(crate) intent_changed: usize,
    pub(crate) unavailable: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) reason: Option<RuntimeRecoveryReason>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum RuntimeRecoveryReason {
    RollbackSourceRequired,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum EmergencyRelease {
    Deadline,
    OwnerAbort,
    OwnerForceRelease,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DaemonRelease {
    backend: Option<String>,
    phase: Phase,
    reason: DaemonReleaseReason,
    at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    outcome: Option<Phase>,
}

fn is_false(value: &bool) -> bool { !value }

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum DaemonReleaseReason {
    OwnerSelected,
    CandidateHealthy,
    SourceSelected,
    VerificationUnavailable,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum ReleaseScan {
    Bus,
    Alarms,
    Schedules,
    OperationNotices,
    QuotaNotices,
    QuotaContinuations,
    Delegations,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum NoticeStage {
    Started,
    DrainTimedOut,
    Finished,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum InterruptState {
    Sending,
    Interrupted,
    TargetChanged,
    Refused,
    OutcomeUnknown,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct InterruptAudit {
    target: Target,
    actor: Actor,
    requested_at: Timestamp,
    status: Option<InterruptState>,
}

pub(crate) enum InterruptClaim {
    Reserved(Target),
    Existing(InterruptState),
}

impl NoticeStage {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::DrainTimedOut => "drainTimedOut",
            Self::Finished => "finished",
        }
    }
}

/// Supervisor observations. Record them only after revalidating the operation
/// identity and completing the named side effect (except BeforeApply).
pub(crate) enum Checkpoint {
    AdmissionClosed,
    SnapshotFence {
        inventory_complete: bool,
        active_turns: usize,
        in_flight_dispatches: usize,
        writers_stopped: bool,
    },
    BeforeApply,
    CandidateApplied,
    Healthy,
    EnterRelease,
    BacklogResolved,
    Recover,
    PredecessorHealthy,
    CancelledBeforeCutover,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RequestRecord {
    owner: bool,
    actor_id: String,
    action_path: String,
    parameters: Value,
    receipt: Receipt,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct State {
    pub host_id: String,
    pub revision: u64,
    pub operation: Option<Operation>,
    pub grants: BTreeMap<String, Grant>,
    requests: Vec<RequestRecord>,
    #[serde(default)]
    pub(crate) pending_notices: BTreeMap<String, Value>,
}

#[derive(Debug)]
pub(crate) struct Error {
    pub status: u16,
    pub code: &'static str,
    pub message: &'static str,
}

impl Error {
    pub(crate) fn new(status: u16, code: &'static str, message: &'static str) -> Self {
        Self {
            status,
            code,
            message,
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for Error {}

fn invalid(message: &'static str) -> Error {
    Error::new(400, "invalid_request", message)
}

fn permission() -> Error {
    Error::new(
        403,
        "permission_denied",
        "maintenance permission is required",
    )
}

fn conflict() -> Error {
    Error::new(
        409,
        "maintenance_revision_conflict",
        "reload maintenance state and try again",
    )
}

pub(crate) fn unavailable() -> Error {
    Error::new(
        503,
        "maintenance_supervisor_unavailable",
        "maintenance supervision is unavailable",
    )
}

impl State {
    pub(crate) fn empty(host_id: &str) -> Self {
        Self {
            host_id: host_id.into(),
            revision: 0,
            operation: None,
            grants: BTreeMap::new(),
            requests: Vec::new(),
            pending_notices: BTreeMap::new(),
        }
    }

    pub(crate) fn allowed(&self, actor: &Actor, permission: Permission) -> bool {
        actor.kind == ActorKind::Owner
            || self.grants.get(&actor.id).is_some_and(|grant| {
                grant.host_id == self.host_id
                    && grant.session_id == actor.id
                    && grant.permissions.contains(&Permission::Start)
                    && grant.permissions.contains(&permission)
            })
    }

    pub(crate) fn change_grant(
        &mut self,
        session_id: &str,
        change: GrantChange,
    ) -> anyhow::Result<Grant> {
        if !crate::upgrade::layout::valid_label(session_id) {
            return Err(invalid("invalid session ID").into());
        }
        let revision = self
            .grants
            .get(session_id)
            .map_or(0, |grant| grant.revision);
        if revision != change.expected_revision {
            return Err(conflict().into());
        }
        self.revision += 1;
        let grant = Grant {
            host_id: self.host_id.clone(),
            session_id: session_id.into(),
            revision: self.revision,
            permissions: change.permissions,
        };
        self.grants.insert(session_id.into(), grant.clone());
        Ok(grant)
    }

    fn replay(
        &self,
        actor: &Actor,
        path: &str,
        id: &str,
        parameters: &Value,
    ) -> anyhow::Result<Option<Receipt>> {
        if id.is_empty() || id.len() > 128 {
            return Err(invalid("requestId must contain 1 to 128 bytes").into());
        }
        let Some(record) = self.requests.iter().find(|record| {
            record.owner == (actor.kind == ActorKind::Owner)
                && record.actor_id == actor.id
                && record.receipt.request_id == id
        }) else {
            return Ok(None);
        };
        if record.parameters != *parameters || record.action_path != path {
            return Err(Error::new(
                409,
                "maintenance_request_conflict",
                "requestId already has another payload",
            )
            .into());
        }
        Ok(Some(record.receipt.clone()))
    }

    fn accept(
        &mut self,
        actor: Actor,
        action_path: String,
        request_id: String,
        parameters: Value,
    ) -> Receipt {
        self.revision += 1;
        let operation = self.operation.as_mut().expect("accepted operation");
        operation.revision = self.revision;
        let receipt = Receipt {
            request_id,
            operation_id: operation.operation_id,
            revision: operation.revision,
            phase: operation.phase,
        };
        self.requests.push(RequestRecord {
            owner: actor.kind == ActorKind::Owner,
            actor_id: actor.id,
            action_path,
            parameters,
            receipt: receipt.clone(),
        });
        receipt
    }

    pub(crate) fn start(
        &mut self,
        actor: Actor,
        input: StartOperation,
        verified_plans: &[Plan],
        now: Timestamp,
    ) -> anyhow::Result<Receipt> {
        if !self.allowed(&actor, Permission::Start) {
            return Err(permission().into());
        }
        let parameters = serde_json::to_value(&input)?;
        if let Some(receipt) = self.replay(&actor, "start", &input.request_id, &parameters)? {
            return Ok(receipt);
        }
        if self
            .operation
            .as_ref()
            .is_some_and(|op| !op.phase.terminal())
        {
            return Err(Error::new(
                409,
                "maintenance_in_progress",
                "an operation is already active",
            )
            .into());
        }
        let plan = verified_plans
            .iter()
            .find(|plan| plan.plan_id == input.plan_id)
            .ok_or_else(|| {
                Error::new(
                    404,
                    "maintenance_plan_unavailable",
                    "the selected release plan is unavailable",
                )
            })?;
        if input.expected_backend != plan.from_backend || input.mode != plan.mode {
            return Err(conflict().into());
        }
        let deadline = input.deadline.unwrap_or(now + TimeDelta::minutes(10));
        if deadline <= now {
            return Err(invalid("deadline must be in the future").into());
        }
        self.operation = Some(Operation {
            operation_id: Uuid::new_v4(),
            host_id: self.host_id.clone(),
            revision: self.revision,
            phase: Phase::Preparing,
            plan: plan.clone(),
            actor: actor.clone(),
            started_at: now,
            deadline,
            readiness_deadline: None,
            release_started_at: None,
            finished_at: None,
            rollback_state: RollbackState::None,
            sessions: Vec::new(),
            blockers: Vec::new(),
            restoration_cohort: BTreeSet::new(),
            confirmed_stops: BTreeMap::new(),
            release_scans: BTreeSet::new(),
            pending_commands: Vec::new(),
            interrupts: BTreeMap::new(),
            interrupt_audit: BTreeMap::new(),
            cancelled_before_cutover: false,
            emergency_release: None,
            owner_release_wait_deadline: None,
            owner_release_wait_timed_out: false,
            daemon_release: None,
            daemon_runtime_recovery: None,
            notices: BTreeSet::from([NoticeStage::Started]),
        });
        let receipt = self.accept(actor, "start".into(), input.request_id, parameters);
        self.queue_notice(NoticeStage::Started);
        Ok(receipt)
    }

    pub(crate) fn command(
        &mut self,
        actor: Actor,
        id: Uuid,
        input: Command,
        now: Timestamp,
    ) -> anyhow::Result<Receipt> {
        let allowed = match input.action {
            Action::ExtendWait => actor.kind == ActorKind::Owner,
            Action::InterruptAgent => self.allowed(&actor, Permission::Interrupt),
            Action::Cancel => self.allowed(&actor, Permission::Cancel),
        };
        if !allowed {
            return Err(permission().into());
        }
        let path = format!("command/{id}");
        let parameters = serde_json::to_value(&input)?;
        if let Some(receipt) = self.replay(&actor, &path, &input.request_id, &parameters)? {
            return Ok(receipt);
        }
        let operation = self
            .operation
            .as_mut()
            .filter(|op| op.operation_id == id)
            .ok_or_else(|| {
                Error::new(
                    404,
                    "maintenance_operation_unknown",
                    "operation was not found",
                )
            })?;
        if operation.revision != input.expected_revision {
            return Err(conflict().into());
        }
        if operation
            .pending_commands
            .iter()
            .any(|command| command.request_id == input.request_id)
            || operation.interrupts.contains_key(&input.request_id)
        {
            return Err(Error::new(
                409,
                "maintenance_request_conflict",
                "operation command identity is already in use",
            )
            .into());
        }
        match input.action {
            Action::ExtendWait => {
                if operation.phase != Phase::Draining || input.target.is_some() {
                    return Err(conflict().into());
                }
                let deadline = input
                    .deadline
                    .filter(|d| *d > operation.deadline && *d > now)
                    .ok_or_else(|| {
                        invalid(
                            "deadline must be in the future and later than the current deadline",
                        )
                    })?;
                operation.deadline = deadline;
            }
            Action::InterruptAgent => {
                let target = input
                    .target
                    .as_ref()
                    .ok_or_else(|| invalid("target is required"))?;
                if operation.phase != Phase::Draining
                    || input.deadline.is_some()
                    || !operation.sessions.iter().any(|session| {
                        session.status == SessionStatus::WaitingForTurn
                            && session.session_id == target.session_id
                            && session.generation == Some(target.generation)
                            && session.turn_id.as_deref() == Some(target.turn_id.as_str())
                    })
                {
                    return Err(Error::new(
                        409,
                        "maintenance_target_changed",
                        "active turn changed",
                    )
                    .into());
                }
                operation.interrupt_audit.insert(input.request_id.clone(), InterruptAudit {
                    target: target.clone(), actor: actor.clone(), requested_at: now, status: None,
                });
                operation.pending_commands.push(input.clone());
            }
            Action::Cancel => {
                if !operation.cancellable() || input.target.is_some() || input.deadline.is_some() {
                    return Err(conflict().into());
                }
                operation.pending_commands.push(input.clone());
            }
        }
        Ok(self.accept(actor, path, input.request_id, parameters))
    }

    pub(super) fn at_revision(&mut self, id: Uuid, revision: u64) -> Result<&mut Operation, Error> {
        self.operation
            .as_mut()
            .filter(|op| op.operation_id == id && op.revision == revision && !op.phase.terminal())
            .ok_or_else(conflict)
    }

    pub(crate) fn observe(
        &mut self,
        id: Uuid,
        revision: u64,
        mut sessions: Vec<Session>,
        mut blockers: Vec<Blocker>,
        now: Timestamp,
    ) -> anyhow::Result<()> {
        let operation = self.at_revision(id, revision)?;
        // Preserve first observation across polling. Refresh evidence at a
        // bounded cadence so owner commands can use the advertised revision.
        let refresh = |previous: Option<Timestamp>| {
            previous.is_none_or(|at| now - at >= TimeDelta::seconds(15))
        };
        for observed in &mut sessions {
            if let Some(previous) = operation
                .sessions
                .iter()
                .find(|row| row.session_id == observed.session_id)
            {
                if previous.status == observed.status
                    && previous.generation == observed.generation
                    && previous.turn_id == observed.turn_id
                    && previous.blocking_reason == observed.blocking_reason
                {
                    observed.blocked_since = previous.blocked_since;
                    if !refresh(previous.last_evidence_at) {
                        observed.last_evidence_at = previous.last_evidence_at;
                    }
                }
            }
        }
        for observed in &mut blockers {
            if let Some(previous) = operation.blockers.iter().find(|row| {
                row.kind == observed.kind
                    && row.reason_code == observed.reason_code
                    && row.detail == observed.detail
            }) {
                observed.first_seen_at = previous.first_seen_at;
                if !refresh(Some(previous.last_evidence_at)) {
                    observed.last_evidence_at = previous.last_evidence_at;
                }
            }
        }
        let drain_timed_out = operation.phase == Phase::Draining
            && now >= operation.deadline
            && operation.notices.insert(NoticeStage::DrainTimedOut);
        if operation.sessions != sessions || operation.blockers != blockers || drain_timed_out {
            operation.sessions = sessions;
            operation.blockers = blockers;
            self.bump_operation();
        }
        if drain_timed_out {
            self.queue_notice(NoticeStage::DrainTimedOut);
        }
        Ok(())
    }

    pub(crate) fn checkpoint(
        &mut self,
        id: Uuid,
        revision: u64,
        checkpoint: Checkpoint,
        now: Timestamp,
    ) -> anyhow::Result<()> {
        let op = self.at_revision(id, revision)?;
        use Checkpoint::*;
        let phase = match (op.phase, checkpoint) {
            (Phase::Preparing, AdmissionClosed) if !op.cancel_requested() => {
                op.restoration_cohort = op
                    .sessions
                    .iter()
                    .filter(|session| session.status != SessionStatus::Offline)
                    .map(|session| session.session_id.clone())
                    .collect();
                Phase::Draining
            }
            (
                Phase::Draining,
                SnapshotFence {
                    inventory_complete: true,
                    active_turns: 0,
                    in_flight_dispatches: 0,
                    writers_stopped: true,
                },
            ) if !op.cancel_requested()
                && !op.sessions.iter().any(|session| {
                    session.turn_id.is_some()
                        || matches!(
                            session.status,
                            SessionStatus::WaitingForTurn | SessionStatus::Unavailable
                        )
                })
                && op
                    .restoration_cohort
                    .iter()
                    .all(|id| op.sessions.iter().any(|session| session.session_id == *id)) =>
            {
                Phase::Snapshotting
            }
            (Phase::Snapshotting, BeforeApply) if !op.cancel_requested() => {
                op.rollback_state = RollbackState::Available;
                Phase::Applying
            }
            (Phase::Applying, CandidateApplied) if !op.cancel_requested() => Phase::Verifying,
            (Phase::Verifying, Healthy) if !op.cancel_requested() => {
                op.readiness_deadline = Some(now + TimeDelta::minutes(5));
                Phase::Restoring
            }
            (Phase::Restoring, EnterRelease)
                if !op.cancel_requested()
                    && (op.restoration_cohort.iter().all(|id| {
                        op.sessions.iter().any(|session| {
                            session.session_id == *id && session.status == SessionStatus::Ready
                        })
                    }) && op.sessions.iter().all(|session| {
                        matches!(
                            session.status,
                            SessionStatus::Ready | SessionStatus::Offline
                        )
                    }) || op
                        .readiness_deadline
                        .is_some_and(|deadline| now >= deadline)) =>
            {
                Phase::Releasing
            }
            (Phase::Releasing, BacklogResolved)
                if op
                    .sessions
                    .iter()
                    .all(|session| session.delivery.pending == 0) =>
            {
                if op.cancelled_before_cutover {
                    Phase::Cancelled
                } else if let Some(outcome) = op.daemon_release.as_ref().and_then(|release| release.outcome) {
                    outcome
                } else if op.rollback_state == RollbackState::Restored {
                    Phase::RolledBack
                } else {
                    Phase::Completed
                }
            }
            (Phase::Applying | Phase::Verifying | Phase::Restoring, Recover)
                if op.rollback_state == RollbackState::Available =>
            {
                op.rollback_state = RollbackState::Restoring;
                Phase::Recovering
            }
            (Phase::Recovering, PredecessorHealthy) => {
                op.rollback_state = RollbackState::Restored;
                op.readiness_deadline = Some(now + TimeDelta::minutes(5));
                op.pending_commands.clear();
                Phase::Restoring
            }
            (Phase::Preparing | Phase::Draining | Phase::Snapshotting, CancelledBeforeCutover)
                if op.cancel_requested() =>
            {
                // Even a pre-cutover cancellation releases inputs already
                // accepted under the maintenance epoch through the inbox.
                if op.phase == Phase::Preparing {
                    op.restoration_cohort = op.sessions.iter()
                        .filter(|session| session.status != SessionStatus::Offline)
                        .map(|session| session.session_id.clone())
                        .collect();
                }
                op.cancelled_before_cutover = true;
                op.pending_commands.clear();
                op.readiness_deadline = Some(now + TimeDelta::minutes(5));
                Phase::Restoring
            }
            _ => return Err(conflict().into()),
        };
        op.phase = phase;
        if phase == Phase::Releasing {
            op.release_started_at = Some(now);
        }
        if phase.terminal() {
            op.finished_at = Some(now);
            op.notices.insert(NoticeStage::Finished);
        }
        self.bump_operation();
        if phase.terminal() {
            self.queue_notice(NoticeStage::Finished);
        }
        Ok(())
    }

    pub(super) fn bump_operation(&mut self) {
        self.revision += 1;
        self.operation.as_mut().expect("mutated operation").revision = self.revision;
    }

    pub(crate) fn request_emergency_release(
        &mut self,
        id: Uuid,
        reason: EmergencyRelease,
        now: Timestamp,
    ) -> anyhow::Result<EmergencyRelease> {
        let op = self.operation.as_mut().filter(|op| op.operation_id == id)
            .ok_or_else(|| Error::new(404, "maintenance_operation_unknown", "operation was not found"))?;
        if let Some(existing) = op.emergency_release {
            if reason != EmergencyRelease::OwnerForceRelease || existing == reason || op.phase.terminal() {
                return Ok(existing);
            }
        }
        if op.phase.terminal() || (reason == EmergencyRelease::Deadline
            && !op.abort_deadline().is_some_and(|deadline| now >= deadline)) {
            return Err(conflict().into());
        }
        op.emergency_release = Some(reason);
        if reason == EmergencyRelease::OwnerForceRelease {
            op.owner_release_wait_deadline = Some(now + TimeDelta::minutes(2));
        }
        if reason != EmergencyRelease::OwnerForceRelease && op.cancellable()
            && matches!(op.phase, Phase::Preparing | Phase::Draining) {
            op.pending_commands.push(Command {
                request_id: format!("emergency-release-{id}"),
                expected_revision: op.revision,
                action: Action::Cancel,
                deadline: None,
                target: None,
            });
        }
        self.bump_operation();
        Ok(reason)
    }

    pub(crate) fn record_owner_release_wait_timeout(&mut self, id: Uuid, now: Timestamp) {
        let Some(op) = self.operation.as_mut().filter(|op| {
            op.operation_id == id && !op.phase.terminal() && op.daemon_release.is_none()
                && !op.owner_release_wait_timed_out
                && op.owner_release_wait_deadline.is_some_and(|deadline| now >= deadline)
        }) else {
            return;
        };
        op.owner_release_wait_timed_out = true;
        self.bump_operation();
    }

    pub(crate) fn record_maintenance_stop(&mut self, session: &str, stop: ConfirmedStop) {
        let Some(op) = self.operation.as_mut().filter(|op| op.phase == Phase::Draining
            && op.restoration_cohort.contains(session)) else {
            return;
        };
        if op.confirmed_stops.get(session) != Some(&stop) {
            op.confirmed_stops.insert(session.to_string(), stop);
            self.bump_operation();
        }
    }

    /// Called under the exclusive writer fence. Automatic recovery also checks
    /// supervisor liveness. The current daemon supplies its compiled identity.
    pub(crate) fn release_abandoned_operation(
        &mut self,
        id: Uuid,
        running_backend: Option<&str>,
        services_healthy: bool,
        recovery: Option<DaemonRuntimeRecovery>,
        now: Timestamp,
    ) -> anyhow::Result<()> {
        let Some(op) = self.operation.as_mut().filter(|op| {
            op.operation_id == id && !op.phase.terminal() && (op.phase != Phase::Releasing
                || (op.daemon_release.is_none() && op.owner_forcing_release()))
        }) else {
            return Ok(());
        };
        let candidate_healthy = running_backend == Some(op.plan.to_backend.as_str())
            && services_healthy && !op.requires_rollback_source();
        let source_healthy = running_backend == Some(op.plan.from_backend.as_str()) && services_healthy;
        let reason = if op.owner_forcing_release() {
            DaemonReleaseReason::OwnerSelected
        } else if candidate_healthy {
            DaemonReleaseReason::CandidateHealthy
        } else if source_healthy {
            DaemonReleaseReason::SourceSelected
        } else {
            DaemonReleaseReason::VerificationUnavailable
        };
        let outcome = if op.cancelled_before_cutover
            || matches!(op.phase, Phase::Preparing | Phase::Draining | Phase::Snapshotting) {
            Phase::Cancelled
        } else if source_healthy {
            op.rollback_state = RollbackState::Restored;
            Phase::RolledBack
        } else if candidate_healthy {
            Phase::Completed
        } else {
            if op.requires_rollback_source() {
                op.rollback_state = RollbackState::Failed;
            }
            Phase::ReleasedUnverified
        };
        op.daemon_release = Some(DaemonRelease {
            backend: running_backend.map(str::to_owned), phase: op.phase, reason, at: now,
            outcome: Some(outcome),
        });
        op.owner_release_wait_deadline = None;
        op.owner_release_wait_timed_out = false;
        op.daemon_runtime_recovery = recovery;
        op.pending_commands.clear();
        op.phase = Phase::Releasing;
        op.release_started_at.get_or_insert(now);
        self.bump_operation();
        Ok(())
    }

    fn queue_notice(&mut self, stage: NoticeStage) {
        let op = self
            .operation
            .as_ref()
            .expect("notification owner operation exists");
        let key = format!("{}/{}/{}", self.host_id, op.operation_id, stage.label());
        let mut notice = serde_json::json!({
            "eventId": key,
            "hostId": self.host_id,
            "operationId": op.operation_id,
            "revision": op.revision,
            "phase": op.phase,
            "stage": stage,
        });
        if stage == NoticeStage::DrainTimedOut {
            let card = op.view(true, true, true);
            notice["deadline"] = card["deadline"].clone();
            notice["sessions"] = card["sessions"].clone();
            notice["allowedActions"] = card["allowedActions"].clone();
        }
        self.pending_notices.entry(key).or_insert(notice);
    }

    pub(crate) fn acknowledge_notice(&mut self, id: &str) {
        self.pending_notices.remove(id);
    }
}

impl Operation {
    pub(crate) fn requires_rollback_source(&self) -> bool {
        self.phase == Phase::Recovering || self.rollback_state == RollbackState::Restoring
    }

    pub(crate) fn can_recover_runtimes_after_takeover(&self) -> bool {
        !self.cancelled_before_cutover && !self.has_daemon_release()
            && (matches!(self.phase, Phase::Applying | Phase::Verifying | Phase::Restoring | Phase::Recovering)
                || (self.phase == Phase::Releasing && self.owner_forcing_release()))
    }

    pub(crate) fn has_daemon_release(&self) -> bool {
        self.daemon_release.is_some()
    }

    pub(crate) fn owner_forcing_release(&self) -> bool {
        self.emergency_release == Some(EmergencyRelease::OwnerForceRelease)
    }

    pub(crate) fn daemon_controls_release(&self) -> bool {
        self.emergency_release.is_some() || self.daemon_release.is_some()
    }

    pub(crate) fn pending_commands(&self) -> &[Command] {
        &self.pending_commands
    }

    pub(crate) fn abort_deadline(&self) -> Option<Timestamp> {
        matches!(self.phase, Phase::Preparing | Phase::Draining)
            .then(|| self.deadline + TimeDelta::minutes(5))
    }

    pub(crate) fn cancel_requested(&self) -> bool {
        self.pending_commands
            .iter()
            .any(|c| c.action == Action::Cancel)
    }

    fn cancellable(&self) -> bool {
        matches!(
            self.phase,
            Phase::Preparing
                | Phase::Draining
                | Phase::Snapshotting
                | Phase::Applying
                | Phase::Verifying
                | Phase::Restoring
        ) && self.rollback_state != RollbackState::Restored
            && !self.cancelled_before_cutover
            && !self.cancel_requested()
    }

    pub(crate) fn view(&self, can_interrupt: bool, can_cancel: bool, owner: bool) -> Value {
        use serde_json::json;
        let active_turn = |session: &Session| {
            self.phase == Phase::Draining
                && session.status == SessionStatus::WaitingForTurn
                && session.generation.is_some()
                && session.turn_id.is_some()
        };
        let action = |name: Action, reason: Option<&str>| json!({"action": name, "enabled": reason.is_none(), "reasonCode": reason});
        let mut result = json!(self);
        let object = result.as_object_mut().expect("operation object");
        object.remove("pendingCommands");
        object.remove("releaseScans");
        object.remove("interrupts");
        if !owner {
            object.remove("interruptAudit");
        }
        object.remove("cancelledBeforeCutover");
        object.remove("restorationCohort");
        object.remove("confirmedStops");
        object.remove("notices");
        object.remove("fromBackend");
        object.remove("toBackend");
        result["allowedActions"] = json!([
            action(
                Action::ExtendWait,
                if !owner {
                    Some("permission_required")
                } else if self.phase != Phase::Draining {
                    Some("phase_changed")
                } else {
                    None
                }
            ),
            action(
                Action::Cancel,
                if !can_cancel {
                    Some("permission_required")
                } else if !self.cancellable() {
                    Some("phase_not_cancellable")
                } else {
                    None
                }
            ),
        ]);
        result["abortDeadline"] = json!(self.abort_deadline());
        for (row, session) in result["sessions"]
            .as_array_mut()
            .into_iter()
            .flatten()
            .zip(&self.sessions)
        {
            let mut interrupt = action(
                Action::InterruptAgent,
                if !can_interrupt {
                    Some("permission_required")
                } else if !active_turn(session) {
                    Some("active_turn_required")
                } else {
                    None
                },
            );
            if active_turn(session) {
                interrupt["target"] = json!({"sessionId": session.session_id, "generation": session.generation, "turnId": session.turn_id});
            }
            row["allowedActions"] = json!([interrupt]);
        }
        if !owner {
            for blocker in result["blockers"].as_array_mut().into_iter().flatten() {
                if let Some(object) = blocker.as_object_mut() {
                    for field in ["paths", "image", "pid"] {
                        object.remove(field);
                    }
                }
            }
        }
        result
    }
}

impl State {
    pub(crate) fn claim_interrupt(
        &mut self,
        id: Uuid,
        request_id: &str,
    ) -> anyhow::Result<InterruptClaim> {
        let op = self
            .operation
            .as_mut()
            .filter(|op| op.operation_id == id)
            .ok_or_else(conflict)?;
        if let Some(receipt) = op.interrupts.get(request_id) {
            return Ok(InterruptClaim::Existing(*receipt));
        }
        if op.phase != Phase::Draining || op.cancel_requested() {
            return Err(conflict().into());
        }
        let target = op
            .pending_commands
            .iter()
            .find(|command| {
                command.action == Action::InterruptAgent && command.request_id == request_id
            })
            .and_then(|command| command.target.clone())
            .ok_or_else(|| {
                Error::new(
                    404,
                    "maintenance_command_unknown",
                    "the exact interrupt command was not found",
                )
            })?;
        op.interrupts
            .insert(request_id.into(), InterruptState::Sending);
        if let Some(audit) = op.interrupt_audit.get_mut(request_id) {
            audit.status = Some(InterruptState::Sending);
        }
        self.bump_operation();
        Ok(InterruptClaim::Reserved(target))
    }

    pub(crate) fn finish_interrupt(
        &mut self,
        id: Uuid,
        request_id: &str,
        result: InterruptState,
    ) -> anyhow::Result<()> {
        let op = self
            .operation
            .as_mut()
            .filter(|op| op.operation_id == id)
            .ok_or_else(conflict)?;
        let receipt = op
            .interrupts
            .get_mut(request_id)
            .filter(|status| **status == InterruptState::Sending)
            .ok_or_else(conflict)?;
        *receipt = result;
        if let Some(audit) = op.interrupt_audit.get_mut(request_id) {
            audit.status = Some(result);
        }
        // A transport-ambiguous send is never repeated. Observation of the
        // target ending still proceeds through the normal drain inventory.
        op.pending_commands.retain(|command| {
            command.action != Action::InterruptAgent || command.request_id != request_id
        });
        self.bump_operation();
        Ok(())
    }

    pub(crate) fn acknowledge_interrupt(
        &mut self,
        id: Uuid,
        revision: u64,
        request_id: &str,
    ) -> anyhow::Result<()> {
        let op = self.at_revision(id, revision)?;
        let previous = op.pending_commands.len();
        op.pending_commands.retain(|command| {
            command.action != Action::InterruptAgent || command.request_id != request_id
        });
        if op.pending_commands.len() != previous {
            self.bump_operation();
        }
        Ok(())
    }
}

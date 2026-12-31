//! Keep the public request strict. Only the persisted declaration and the
//! enclosing action (outside DeclareRequest's deny_unknown_fields) carry the
//! extension. Both old schedulers evaluate Any([]) as false, even after yield,
//! reset or a due timestamp. New client requests cannot create this sentinel.
use super::{
    external::{Completion, Context, Plan},
    ActionRequest, AttemptIdentity, ContinuationData, ContinuationRecord, Declaration,
    DeclareRequest, Phase, ResetRequest, Submission, Until, WakeCondition,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

fn barrier() -> WakeCondition {
    WakeCondition::Children {
        children: Vec::new(),
        until: Until::Any,
    }
}

fn external(wake: &WakeCondition) -> bool {
    match wake {
        WakeCondition::After { .. } | WakeCondition::Children { .. } => false,
        WakeCondition::Command { .. }
        | WakeCondition::File { .. }
        | WakeCondition::Http { .. }
        | WakeCondition::ProcessExit { .. } => true,
    }
}

// Only the on-disk extension is forward compatible. Unknown host adapters
// have no executable meaning here. Preserve the inert legacy wake instead.
fn read_extension<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<WakeCondition>, D::Error> {
    let Some(raw) = Option::<serde_json::Value>::deserialize(d)? else {
        return Ok(None);
    };
    match serde_json::from_value(raw) {
        Ok(wake) => Ok(Some(wake)),
        Err(_) => Ok(Some(barrier())),
    }
}

fn split(wake: &mut Option<WakeCondition>) -> Option<WakeCondition> {
    if wake.as_ref().is_some_and(external) {
        wake.replace(barrier())
    } else {
        None
    }
}

fn restore(wake: &mut Option<WakeCondition>, extension: Option<WakeCondition>) {
    // Leave early r357 inline conditions alone. For split records, neither
    // side of a conflicting pair is safe to execute. Recover as interrupted.
    if let Some(value) = extension {
        *wake = Some(if external(&value) && *wake == Some(barrier()) {
            value
        } else {
            barrier()
        });
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct StoredDeclaration {
    source: AttemptIdentity,
    note: String,
    wake: Option<WakeCondition>,
    #[serde(
        default,
        deserialize_with = "read_extension",
        skip_serializing_if = "Option::is_none"
    )]
    external_wake: Option<WakeCondition>,
    revision: u64,
    yielded_at: Option<DateTime<Utc>>,
}

impl From<Declaration> for StoredDeclaration {
    fn from(
        Declaration {
            source,
            note,
            mut wake,
            revision,
            yielded_at,
        }: Declaration,
    ) -> Self {
        let external_wake = split(&mut wake);
        Self {
            source,
            note,
            wake,
            external_wake,
            revision,
            yielded_at,
        }
    }
}

impl TryFrom<StoredDeclaration> for Declaration {
    type Error = &'static str;
    fn try_from(value: StoredDeclaration) -> Result<Self, Self::Error> {
        let StoredDeclaration {
            source,
            note,
            mut wake,
            external_wake,
            revision,
            yielded_at,
        } = value;
        restore(&mut wake, external_wake);
        Ok(Self {
            source,
            note,
            wake,
            revision,
            yielded_at,
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub(super) enum StoredAction {
    Declare {
        request: DeclareRequest,
        #[serde(
            rename = "externalWake",
            deserialize_with = "read_extension",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        external_wake: Option<WakeCondition>,
    },
    Reset {
        request: ResetRequest,
    },
}

impl From<ActionRequest> for StoredAction {
    fn from(value: ActionRequest) -> Self {
        match value {
            ActionRequest::Declare { mut request } => {
                let external_wake = split(&mut request.wake);
                Self::Declare {
                    request,
                    external_wake,
                }
            }
            ActionRequest::Reset { request } => Self::Reset { request },
        }
    }
}

impl TryFrom<StoredAction> for ActionRequest {
    type Error = &'static str;
    fn try_from(value: StoredAction) -> Result<Self, Self::Error> {
        Ok(match value {
            StoredAction::Declare {
                mut request,
                external_wake,
            } => {
                restore(&mut request.wake, external_wake);
                Self::Declare { request }
            }
            StoredAction::Reset { request } => Self::Reset { request },
        })
    }
}

// A legacy scheduler also looks at resume_pending(). Hiding only the
// declaration is insufficient once an unclaimed Ready wake is queued.
pub(super) mod current {
    use super::*;

    pub fn serialize<S: serde::Serializer>(
        record: &Option<ContinuationRecord>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        if let Some(r) = record.as_ref().filter(|r| {
            r.state == Phase::Ready
                && (r.lost_external() || r.declaration.wake.as_ref().is_some_and(external))
        }) {
            let mut stored = r.clone();
            stored.state = Phase::Waiting;
            stored.external_ready = true;
            return s.serialize_some(&stored);
        }
        record.serialize(s)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        d: D,
    ) -> Result<Option<ContinuationRecord>, D::Error> {
        let mut record = Option::<ContinuationRecord>::deserialize(d)?;
        if let Some(r) = record.as_mut() {
            let ready = std::mem::take(&mut r.external_ready);
            if r.lost_external() && !r.interruption_scheduled() {
                // An unfamiliar condition must never inherit an executable
                // plan or a stale result, even when the sibling field survived.
                r.external = None;
                if matches!(r.state, Phase::Ready | Phase::Waiting) {
                    r.state = Phase::Waiting;
                    r.next_wake_at = None;
                }
            } else if ready
                && r.state == Phase::Waiting
                && r.external
                    .as_ref()
                    .is_some_and(|plan| plan.result.is_some())
            {
                r.state = Phase::Ready;
            }
        }
        Ok(record)
    }
}

const INTERRUPTED_OPERATION: &str = "lost-external-wake";

impl ContinuationRecord {
    pub(crate) fn lost_external(&self) -> bool {
        matches!(&self.declaration.wake, Some(WakeCondition::Children { children, until: Until::Any }) if children.is_empty())
    }

    pub(super) fn interruption_scheduled(&self) -> bool {
        self.external.as_ref().is_some_and(|plan| {
            plan.context.operation_id == INTERRUPTED_OPERATION
                && plan.context.attempt == self.declaration.source
                && matches!(plan.result, Some(Completion::Interrupted))
        })
    }
}

impl ContinuationData {
    // Project twice, committing only against the original AskStore revision.
    // Reuse the original wake and its admission CAS. No adapter sees this plan.
    pub(super) fn settle_lost_external(&mut self, now: DateTime<Utc>) {
        let Some(record) = self.current.as_ref().filter(|r| {
            r.lost_external()
                && matches!(r.state, Phase::Waiting | Phase::Ready)
                && r.declaration.yielded_at.is_some()
                && r.running_attempt.is_none()
                && !r.reconciling
                && r.wake
                    .as_ref()
                    .is_some_and(|wake| matches!(wake.submission, Submission::Unclaimed))
        }) else {
            return;
        };
        self.waited_external_wake = None;
        if record.interruption_scheduled() {
            return;
        }
        let due = self.external_due(now.max(record.deadline_at));
        let record = self.current.as_mut().expect("checked current");
        record.external = Some(Plan {
            context: Context {
                attempt: record.declaration.source.clone(),
                operation_id: INTERRUPTED_OPERATION.into(),
                deadline_at: record.deadline_at,
                timeout_seconds: 0,
            },
            baseline: serde_json::Value::Null,
            command_claimed: false,
            result: Some(Completion::Interrupted),
        });
        record.next_wake_at = Some(due);
        record.state = Phase::Waiting;
        record.revision += 1;
    }
}

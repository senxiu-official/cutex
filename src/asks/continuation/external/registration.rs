//! Two passes through the authenticated operation. A dry run never commits
//! its draft. Replays bypass the host probe, including after the turn ends.
use super::super::{AttemptIdentity, Phase, WakeCondition};
use super::{Context, Plan, Spec};
use crate::asks::store::{AskError, AskState};
use crate::config::ExternalCommandLimits;
use chrono::{DateTime, Duration, Utc};
use serde_json::Value;

#[derive(Default)]
pub(in crate::asks) struct Registration {
    pending: Option<(Context, Spec)>,
    prepared: Option<(Plan, Spec, Option<ExternalCommandLimits>)>,
}

fn error(code: &'static str) -> AskError {
    AskError::new(
        code,
        format!("The handler host refused the wake condition ({code})."),
    )
}

fn quotas(
    state: &AskState,
    attempt: &AttemptIdentity,
    limits: ExternalCommandLimits,
) -> Result<(), AskError> {
    let (mut agent, mut host) = (0, 0);
    for ask in state.asks.values() {
        if ask.ask_id == attempt.delegation_id
            || ask.remote.is_some()
            || !ask.is_open()
            || ask.follow_up_ended
        {
            continue;
        }
        let Some(record) = ask.bounded_continuation.current.as_ref() else {
            continue;
        };
        if !matches!(
            record.state,
            Phase::Declared | Phase::Waiting | Phase::Paused
        ) || !matches!(record.declaration.wake, Some(WakeCondition::Command { .. }))
            || !record.external.as_ref().is_some_and(|p| p.result.is_none())
        {
            continue;
        }
        host += 1;
        if ask.target_cutex_session_id == attempt.owner_session_id {
            agent += 1
        }
        if agent >= limits.per_agent {
            return Err(error("command_agent_limit"));
        }
        if host >= limits.per_host {
            return Err(error("command_host_limit"));
        }
    }
    Ok(())
}

impl Registration {
    pub(in crate::asks::continuation) fn validate(
        &mut self,
        state: &AskState,
        attempt: &AttemptIdentity,
        wake: Option<&WakeCondition>,
        now: DateTime<Utc>,
    ) -> Result<Option<Plan>, AskError> {
        let Some((spec, timeout_seconds)) = wake.and_then(WakeCondition::external) else {
            return Ok(None);
        };
        if let Some((plan, original, limits)) = &self.prepared {
            if original != &spec
                || plan.context.attempt != *attempt
                || plan.context.timeout_seconds != timeout_seconds
            {
                return Err(error("stale_wake"));
            }
            if let Some(limits) = limits {
                quotas(state, attempt, *limits)?;
            }
            return Ok(Some(plan.clone()));
        }
        self.pending = Some((
            Context {
                attempt: attempt.clone(),
                operation_id: crate::asks::new_id("wake"),
                deadline_at: now + Duration::seconds(i64::from(timeout_seconds)),
                timeout_seconds,
            },
            spec,
        ));
        Err(error("condition_preflight"))
    }

    fn prepare(&mut self, ctx: Context, spec: Spec) -> Result<(), AskError> {
        let (baseline, limits) = match &spec {
            Spec::Command { .. } => {
                let limits = crate::config::external_command_limits()
                    .map_err(|_| error("command_limits_unavailable"))?;
                if ctx.timeout_seconds > limits.timeout_seconds {
                    return Err(error("command_timeout_limit"));
                }
                (
                    super::super::external_command::prepare(&ctx, &spec).map_err(error)?,
                    Some(limits),
                )
            }
            _ => (
                super::super::external_watch::prepare(&ctx, &spec).map_err(error)?,
                None,
            ),
        };
        self.prepared = Some((
            Plan {
                context: ctx,
                baseline,
                command_claimed: false,
                result: None,
            },
            spec,
            limits,
        ));
        Ok(())
    }
}

pub(in crate::asks) fn coordinate(
    mut execute: impl FnMut(&mut Registration) -> Result<Value, AskError>,
) -> Result<Value, AskError> {
    let mut registration = Registration::default();
    let result = execute(&mut registration);
    if !matches!(&result, Err(error) if error.code == "condition_preflight") {
        return result;
    }
    let Some((ctx, spec)) = registration.pending.take() else {
        return result;
    };
    // At this point both the authority and AskStore fences have been dropped.
    registration.prepare(ctx, spec)?;
    execute(&mut registration)
}

#[cfg(test)]
impl Registration {
    // Inert fixture for testing the authenticated commit and store fence.
    // This does not authorize a host adapter to execute a command.
    pub(in crate::asks::continuation) fn synthetic(
        attempt: AttemptIdentity,
        wake: &WakeCondition,
        now: DateTime<Utc>,
        limits: ExternalCommandLimits,
    ) -> Self {
        let (spec, timeout_seconds) = wake.external().unwrap();
        let context = Context {
            attempt,
            operation_id: crate::asks::new_id("wake"),
            timeout_seconds,
            deadline_at: now + Duration::seconds(timeout_seconds.into()),
        };
        let limits = matches!(spec, Spec::Command { .. }).then_some(limits);
        Self {
            pending: None,
            prepared: Some((
                Plan {
                    context,
                    command_claimed: false,
                    baseline: serde_json::json!({"opaque":"private-baseline"}),
                    result: None,
                },
                spec,
                limits,
            )),
        }
    }
}

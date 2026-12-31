use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use chrono::Utc;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::maintenance::{self, Actor, ActorKind, Error, Store};
use crate::management::server::{ManagementNativeForwardError, ManagementRequestContext};

#[path = "maintenance_takeover.rs"]
mod takeover;
use takeover::LocalManagement;

#[cfg(test)]
#[path = "maintenance_api_tests.rs"]
mod tests;

const PATH: &str = "/v2/host/maintenance";
const OPERATIONS: &str = "/v2/host/maintenance/operations";
pub(super) const CHANGED_EVENT: &str = "cutex/host/maintenanceChanged";
pub(super) const NOTICE_EVENT: &str = "cutex/host/maintenanceNotice";

pub(super) fn remember_stop(session: &str, generation: u64) -> anyhow::Result<()> {
    use crate::session::runtime_stop::{self, StopState};
    let Some(store) = Store::configured()? else { return Ok(()); };
    let Some(row) = crate::session::store::shared_session_row(session)? else { return Ok(()); };
    if row.runtime_generation != generation || runtime_stop::state(session, generation) != Some(StopState::Offline) {
        return Ok(());
    }
    store.update(|state| {
        state.record_maintenance_stop(session, maintenance::ConfirmedStop { generation, updated_at: row.updated_at.clone() });
        Ok(())
    })
}

pub fn start_watcher(
    context: ManagementRequestContext,
    socket: Option<SocketAddr>,
    root_token: Option<String>,
) -> anyhow::Result<()> {
    if !maintenance::is_configured() {
        return Ok(());
    }
    let management = LocalManagement::new(socket, root_token).map_err(|reason| {
        eprintln!("maintenance takeover verification unavailable at startup: {reason}");
    }).ok();
    std::thread::Builder::new().name("cutex-maintenance-takeover".into()).spawn(move || {
        let mut health_wait = None;
        loop {
            if let Err(error) = enforce_operation_deadline(context, management.as_ref(), &mut health_wait) {
                eprintln!("maintenance takeover: {error:#}");
            }
            std::thread::sleep(Duration::from_secs(1));
        }
    })?;
    std::thread::Builder::new().name("cutex-maintenance-completions".into()).spawn(move || {
        let mut cursor = 0;
        loop {
            if let Err(error) = publish_handed_off_completions(&mut cursor) {
                eprintln!("ordinary completion publisher: {error:#}");
            }
            std::thread::sleep(std::time::Duration::from_secs(1));
        }
    })?;
    std::thread::Builder::new()
        .name("cutex-maintenance-watch".into())
        .spawn(move || {
            let mut last = None;
            let mut receipt_cursor = 0;
            let mut ledger_cursor = 0;
            let mut handoff_cursor = 0;
            let mut wake_cursor = None;
            loop {
                if let Err(error) = publish(&mut last) {
                    eprintln!("maintenance event publisher: {error:#}");
                }
                if let Err(error) = project_owner_holds(&mut ledger_cursor) {
                    eprintln!("maintenance input ledger projection: {error:#}");
                }
                if let Err(error) = release_one(context, &mut receipt_cursor) {
                    eprintln!("maintenance release worker: {error:#}");
                }
                if let Err(error) = handoff_expired(&mut handoff_cursor) {
                    eprintln!("maintenance release handoff: {error:#}");
                }
                if let Err(error) = wake_transferred_owner_inputs(&mut wake_cursor) {
                    eprintln!("maintenance owner queue wake: {error:#}");
                }
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        })?;
    Ok(())
}

fn enforce_operation_deadline(
    context: ManagementRequestContext,
    management: Option<&LocalManagement>,
    health_wait: &mut Option<(Uuid, Instant)>,
) -> anyhow::Result<()> {
    use maintenance::{EmergencyRelease, Phase};
    let Some(store) = Store::configured()? else {
        return Ok(());
    };
    let Some(op) = store.read()?.operation.filter(|op| !op.phase.terminal()) else {
        return Ok(());
    };
    let now = Utc::now();
    if op.emergency_release.is_none() && op.abort_deadline().is_some_and(|deadline| now >= deadline) {
        store.update(|state| {
            let still_due = state.operation.as_ref().is_some_and(|current| {
                current.operation_id == op.operation_id && current.abort_deadline().is_some_and(|deadline| now >= deadline)
            });
            if still_due {
                state.request_emergency_release(op.operation_id, EmergencyRelease::Deadline, now)?;
            }
            Ok(())
        })?;
    }
    let Some(op) = store.read()?.operation.filter(|current| current.operation_id == op.operation_id && !current.phase.terminal()) else {
        return Ok(());
    };
    if matches!(op.phase, Phase::Preparing | Phase::Draining) && !op.daemon_controls_release() {
        return Ok(());
    }
    // The kit owns every host mutation until its supervisor exits. A stale
    // or absent heartbeat alone cannot transfer that authority.
    let Some(supervisor) = store.supervise()? else {
        if !op.owner_release_wait_timed_out && op.owner_release_wait_deadline.is_some_and(|deadline| now >= deadline) {
            store.update(|state| {
                state.record_owner_release_wait_timeout(op.operation_id, now);
                Ok(())
            })?;
        }
        return Ok(());
    };
    let Some(op) = store.read()?.operation.filter(|current| current.operation_id == op.operation_id && !current.phase.terminal()) else {
        return Ok(());
    };
    let running = crate::build_info::COMMIT;
    let recover_runtimes = op.can_recover_runtimes_after_takeover();
    let known_post_cutover = recover_runtimes
        && running.is_some_and(|commit| commit == op.plan.from_backend || commit == op.plan.to_backend);
    let healthy = known_post_cutover && management.is_some_and(|api| api.healthy(&op, running.expect("known build")));
    if known_post_cutover && !healthy {
        if health_wait.is_none_or(|(id, _)| id != op.operation_id) {
            *health_wait = Some((op.operation_id, Instant::now()));
        }
        if health_wait.is_some_and(|(_, start)| start.elapsed() < Duration::from_secs(15)) {
            return Ok(());
        }
    }
    let Some(_kit_writes) = store.try_kit_writes()? else {
        return Ok(());
    };
    // Each generation-fenced Management call takes a shared dispatch lease.
    // Keep the supervisor and writer fences through the restore pass.
    let recovery = recover_abandoned_runtimes(&op, running, healthy, || {
        supervisor.with_takeover_restore(op.operation_id, || {
            management.expect("verified management API").restore(&op, context.load_runtime_status)
        })
    })?;
    let Some(_dispatches_drained) = store.try_dispatch_lock(true)? else {
        return Ok(());
    };
    store.update(|state| {
        state.release_abandoned_operation(op.operation_id, running, healthy, recovery, Utc::now())?;
        let Some(current) = state.operation.as_mut().filter(|current| {
            current.operation_id == op.operation_id && current.phase == Phase::Releasing
        }) else {
            return Ok(());
        };
        store.update_delivery_counts(current)?;
        if current.sessions.iter().any(|session| session.delivery.pending != 0) {
            return Ok(());
        }
        state.checkpoint(op.operation_id, state.revision, maintenance::Checkpoint::BacklogResolved, Utc::now())
    })
}

fn recover_abandoned_runtimes(
    op: &maintenance::Operation,
    running: Option<&str>,
    healthy: bool,
    restore: impl FnOnce() -> anyhow::Result<maintenance::DaemonRuntimeRecovery>,
) -> anyhow::Result<Option<maintenance::DaemonRuntimeRecovery>> {
    if !op.can_recover_runtimes_after_takeover() {
        return Ok(None);
    }
    let awaiting_source = op.requires_rollback_source() && running != Some(op.plan.from_backend.as_str());
    if healthy && !awaiting_source {
        return restore().map(Some);
    }
    Ok(Some(maintenance::DaemonRuntimeRecovery {
        unavailable: op.restoration_cohort.len(),
        reason: awaiting_source.then_some(maintenance::RuntimeRecoveryReason::RollbackSourceRequired),
        ..Default::default()
    }))
}

fn releasing_operation(store: &Store) -> anyhow::Result<Option<maintenance::Operation>> {
    // The inbox takes a short drain barrier and rechecks this operation
    // after reading the candidate page. No repository call holds the fence.
    Ok(store.read()?.operation.filter(|op| op.phase == maintenance::Phase::Releasing
        && (!op.owner_forcing_release() || op.has_daemon_release())))
}

fn handoff_expired(cursor: &mut i64) -> anyhow::Result<()> {
    use maintenance::inbox::Source;
    let Some(store) = Store::configured()? else {
        return Ok(());
    };
    let Some(op) = releasing_operation(&store)? else {
        return Ok(());
    };
    let heads = store.handoff_heads(&op, Utc::now(), *cursor)?;
    *cursor = heads.last().map_or(0, |head| head.item.ordinal);
    for mut head in heads {
        let source = head.item.input.source;
        if source.publishes_without_runtime() {
            store.forward_completion(&head)?;
            continue;
        }
        let result = if source == Source::OwnerInput {
            if !head.was_dispatched && !store.reserve_owner_handoff(&mut head)? {
                continue;
            }
            handoff_owner_input(&store, &head)
        } else {
            Ok(Some("ordinaryDelivery"))
        };
        let result = match result {
            Ok(Some(result)) => result,
            Ok(None) => continue,
            Err(error) => {
                eprintln!("maintenance handoff {}: {error:#}", head.item.ordinal);
                continue;
            }
        };
        let settled = if result == "outcomeUnknown" {
            store.quarantine_unknown_owner(&head)?
        } else {
            store.complete_handoff(&head)?
        };
        if !settled {
            continue;
        }
        if let Err(error) = record_completion_handoff(&head.item, result) {
            eprintln!("maintenance handoff audit {}: {error:#}", head.item.ordinal);
        }
    }
    Ok(())
}

fn record_completion_handoff(item: &maintenance::inbox::Item, result: &str) -> anyhow::Result<()> {
    let input = &item.input;
    super::server::append_cutex_event(
            super::repository::management_v2_repository()?,
            &input.recipient,
            super::model::EventCorrelation {
                management_request_id: Some(format!("maintenance-handoff/{}/{}", item.operation_id, item.ordinal)),
                ..Default::default()
            },
            "cutex/runtime/maintenanceDeliveryHandoff",
            json!({
                "operationId": item.operation_id, "source": input.source,
                "inputId": input.event_id, "result": result,
            }),
        )?;
    Ok(())
}

fn wake_transferred_owner_inputs(cursor: &mut Option<(Uuid, i64)>) -> anyhow::Result<()> {
    let Some(store) = Store::configured()? else { return Ok(()); };
    let Some(op) = store.read()?.operation.filter(|op| op.phase.terminal()) else { return Ok(()); };
    let Some(fence) = store.try_dispatch_lock(false)? else { return Ok(()); };
    drop(fence);
    let after = cursor.filter(|(id, _)| *id == op.operation_id).map_or(0, |(_, ordinal)| ordinal);
    for (ordinal, recipient) in store.transferred_owner_recipients(op.operation_id, after)? {
        // The terminal transition and its dispatch fence ended before this
        // pass. The ordinary admission driver now sees the queue as runnable.
        super::admission::changed(&recipient);
        *cursor = Some((op.operation_id, ordinal));
    }
    Ok(())
}

fn publish_handed_off_completions(cursor: &mut i64) -> anyhow::Result<()> {
    use maintenance::inbox::Source;
    let Some(store) = Store::configured()? else { return Ok(()); };
    // A subsequent operation must still be able to fence ordinary writers.
    let _completion = match store.reserve_completion_write() {
        Ok(permit) => permit,
        Err(error) if error.is::<maintenance::Hold>() => return Ok(()),
        Err(error) => return Err(error),
    };
    if store.read()?.operation.is_some_and(|op| !op.phase.terminal()) {
        // Release reaches a terminal checkpoint without waiting for this
        // publisher, even if either of the ordinary stores is unavailable.
        return Ok(());
    }
    let claims = store.ordinary_completions(Utc::now(), *cursor)?;
    *cursor = claims.last().map_or(0, |claim| claim.item.ordinal);
    for claim in claims {
        let result = match claim.item.input.source {
            Source::DelegationWrite => publish_delegation_write(&store, &claim),
            Source::FinalReply => release_final_reply(&store, &claim),
            _ => store.quarantine_completion(&claim.item, &"invalid completion source"),
        };
        if let Err(error) = result {
            eprintln!("ordinary completion {} remains durable: {error:#}", claim.item.ordinal);
            if let Err(defer_error) = store.defer_ordinary_completion(&claim, Utc::now()) {
                eprintln!("ordinary completion {} retry status: {defer_error:#}", claim.item.ordinal);
            }
        }
    }
    Ok(())
}

fn handoff_owner_input(store: &Store, head: &maintenance::inbox::Handoff) -> anyhow::Result<Option<&'static str>> {
    let item = &head.item;
    use super::input_ledger_owner::{maintenance_handoff, Handoff};
    use super::user_input::{InputDelivery, QueueEnqueueDecision};
    use maintenance::inbox::Settlement;
    let repository = super::user_input::user_input_repository()?;
    if let Some(receipt) = owner_delivery_receipt(repository, item)? {
        return Ok(Some(match receipt {
            Settlement::Delivered => "alreadyDelivered",
            _ => "ordinaryDelivery",
        }));
    }
    let input = &item.input;
    let params = match super::user_input::parse_user_input_submit_params(&input.payload["params"]) {
        Ok(params) => params,
        Err(error) => {
            store.quarantine_completion(item, &error)?;
            return Ok(None);
        }
    };
    let Some(request) = input.payload["requestId"].as_str().filter(|id| !id.is_empty()) else {
        store.quarantine_completion(item, &"owner input is missing its request ID")?;
        return Ok(None);
    };
    let session = &input.recipient;
    // A missing C-010 receipt cannot disprove a send after dispatch began.
    // Only a held row (including a confirmed no-write) may enter the queue.
    if head.was_dispatched || matches!(repository.delivery(session, &input.event_id)?,
        Some(InputDelivery::Sending { .. } | InputDelivery::Unknown { .. })) {
        maintenance_handoff(session, &params.client_user_message_id, &params, Handoff::Unknown);
        return Ok(Some("outcomeUnknown"));
    }
    let record = crate::session::store::shared_session_row(session)?;
    let Some(record) = record.as_ref().filter(|record| !crate::agent_management::agent_execution_blocked(record)) else {
        maintenance_handoff(session, &input.event_id, &params, Handoff::Unavailable);
        return Ok(Some("recipientUnavailable"));
    };
    match repository.enqueue(session, record.app_server_thread_id().unwrap_or(""), request, &params)? {
        QueueEnqueueDecision::Queued(_) | QueueEnqueueDecision::Deduplicated(_) => {
            maintenance_handoff(session, &input.event_id, &params, Handoff::Queued);
            Ok(Some("queued"))
        }
        QueueEnqueueDecision::ClientMessageConflict => Ok(Some("clientMessageConflict")),
    }
}

fn project_owner_holds(cursor: &mut i64) -> anyhow::Result<()> {
    if !super::input_ledger::enabled() {
        return Ok(());
    }
    let Some(store) = Store::configured()? else {
        return Ok(());
    };
    let Some(operation) = store.read()?.operation.filter(|op| !op.phase.terminal()) else {
        return Ok(());
    };
    let items = store.held_owner_page(operation.operation_id, *cursor)?;
    *cursor = items.last().map_or(0, |item| item.ordinal);
    for item in items {
        let params =
            super::user_input::parse_user_input_submit_params(&item.input.payload["params"])
                .map_err(anyhow::Error::msg)?;
        super::input_ledger_owner::maintenance_held(
            &item.input.recipient,
            &params,
            &item.input.payload["params"],
            operation.operation_id,
        );
    }
    Ok(())
}

fn release_one(context: ManagementRequestContext, receipt_cursor: &mut i64) -> anyhow::Result<()> {
    use maintenance::inbox::{Settlement, Source};
    let Some(store) = Store::configured()? else {
        return Ok(());
    };
    let Some(operation) = store.read()?.operation else {
        return Ok(());
    };
    if operation.daemon_controls_release() {
        // Under forced release the handoff writer owns terminal transitions.
        // An unavailable result store must never block that work.
        return Ok(());
    }
    if operation.phase == maintenance::Phase::Releasing {
        reconcile_receipts(&store, operation.operation_id, receipt_cursor)?;
    }
    let Some((item, observed)) = store.ready_release_head(
        &operation,
        Utc::now(),
        &[Source::OwnerInput, Source::FinalReply, Source::DelegationWrite],
        |item| {
            if matches!(item.input.source, Source::FinalReply | Source::DelegationWrite) {
                return Ok(Some(None));
            }
            Ok((context.load_runtime_status)(&item.input.recipient)?
                .filter(|status| status.connected && !status.thread_id.is_empty())
                .map(Some))
        },
    )? else {
        return Ok(());
    };
    let id = item.input.recipient.clone();
    let runtime = || (context.load_runtime_status)(&id);
    let Some(_lease) = store.try_dispatch_lock(false)? else {
        return Ok(());
    };
    let generation = observed.as_ref().map_or(0, |status| status.runtime_generation);
    let Some(claim) = store.claim_head(item, generation, Utc::now())? else {
        return Ok(());
    };
    let Some(observed) = observed else {
        return if claim.item.input.source == Source::DelegationWrite {
            publish_delegation_write(&store, &claim)
        } else {
            release_final_reply(&store, &claim)
        };
    };
    let inputs = super::user_input::user_input_repository()?;
    if let Some(settlement) = owner_delivery_receipt(inputs, &claim.item)? {
        return store.settle_head(&claim, settlement, Utc::now());
    }
    let current = runtime().ok().flatten().filter(|status| {
        status.connected
            && status.runtime_generation == observed.runtime_generation
            && status.thread_id == observed.thread_id
    });
    let Some(current) = current else {
        return store.settle_head(&claim, Settlement::ConfirmedNoWrite, Utc::now());
    };
    let record = crate::session::store::shared_session_row(&id)
        .ok()
        .flatten();
    let Some(record) = record.filter(|record| {
        record.runtime_generation == current.runtime_generation
            && record.app_server_thread_id() == Some(current.thread_id.as_str())
            && !crate::agent_management::agent_execution_blocked(record)
    }) else {
        return store.settle_head(&claim, Settlement::ConfirmedNoWrite, Utc::now());
    };
    let payload = &claim.item.input.payload;
    let request = super::server::ValidatedCutexRequest {
        request_id: payload["requestId"]
            .as_str()
            .ok_or_else(maintenance::unavailable)?
            .into(),
        method: "cutex/userInput/submit".into(),
        params: payload["params"].clone(),
    };
    // Prefer an ordinary, current admission request. A paused recipient
    // goes through its normal durable owner queue and never auto-resumes.
    let Ok(repository) = super::repository::management_v2_repository() else {
        return store.settle_head(&claim, Settlement::ConfirmedNoWrite, Utc::now());
    };
    let _owner = crate::management::users::authenticated_owner_request(true);
    let _owner_input = crate::management::users::authenticated_owner_input(true);
    let response = super::server::dispatch_user_input_submit_inner(
        repository,
        context.handle_user_input,
        &id,
        &json!({
            "native": {"threadId": current.thread_id},
            "runtime": {"backend": record.runtime_backend},
        }),
        &request,
        true,
    );
    let settlement = match response {
        Ok(result) if result["appServerAccepted"] == true => Settlement::Delivered,
        Ok(result) if result["disposition"] == "queued" => Settlement::Transferred,
        Err(error) if !error.outcome_unknown && error.retryable => Settlement::ConfirmedNoWrite,
        _ => Settlement::OutcomeUnknown,
    };
    store.settle_head(&claim, settlement, Utc::now())
}

fn reconcile_receipts(store: &Store, operation: Uuid, cursor: &mut i64) -> anyhow::Result<()> {
    use super::user_input::user_input_repository;
    use maintenance::inbox::{Settlement, Source};

    let claims = store.unsettled_claims(operation, *cursor, 16)?;
    *cursor = claims.last().map_or(0, |claim| claim.item.ordinal);
    if claims.is_empty() {
        return Ok(());
    }
    let repository = user_input_repository()?;
    for claim in claims {
        let input = &claim.item.input;
        if matches!(input.source, Source::FinalReply | Source::DelegationWrite) {
            let Some(_lease) = store.try_dispatch_lock(false)? else { continue };
            if input.source == Source::DelegationWrite {
                publish_delegation_write(store, &claim)?;
            } else {
                reconcile_final_reply(store, &claim)?;
            }
            continue;
        }
        if input.source != Source::OwnerInput {
            continue;
        }
        if let Some(settlement) = owner_delivery_receipt(repository, &claim.item)? {
            store.settle_head(&claim, settlement, Utc::now())?;
        }
    }
    Ok(())
}

fn publish_delegation_write(store: &Store, claim: &maintenance::inbox::Claim) -> anyhow::Result<()> {
    use crate::asks::deliver::DeferredOutcome;
    use maintenance::inbox::Settlement;
    match crate::asks::deliver::apply_deferred(&claim.item) {
        Ok(DeferredOutcome::Applied) => store.settle_head(claim, Settlement::Delivered, Utc::now()),
        Ok(DeferredOutcome::ExpiredAttempt) => {
            record_completion_handoff(&claim.item, "delegationAttemptExpired")?;
            store.settle_head(claim, Settlement::Delivered, Utc::now())
        }
        Ok(DeferredOutcome::DelegationUnavailable) => {
            record_completion_handoff(&claim.item, "delegationUnavailable")?;
            store.quarantine_completion(&claim.item, &"delegation no longer available")
        }
        Err(error) if error.is::<serde_json::Error>() => store.quarantine_completion(&claim.item, &error),
        Err(error) => Err(error),
    }
}

fn owner_delivery_receipt(
    repository: &super::user_input::UserInputRepository,
    item: &maintenance::inbox::Item,
) -> anyhow::Result<Option<maintenance::inbox::Settlement>> {
    use super::input_ledger::{self, InputState};
    use super::user_input::InputDelivery;
    use maintenance::inbox::Settlement;

    let input = &item.input;
    let session = &input.recipient;
    let id = &input.event_id;
    let delivery = repository.delivery(session, id)?;
    if matches!(delivery, Some(InputDelivery::Accepted { .. })) {
        return Ok(Some(Settlement::Delivered));
    }
    if super::input_disposal::requested(session, id)? {
        return Ok(Some(Settlement::Transferred));
    }
    if input_ledger::enabled() {
        let ledger = input_ledger::default_ledger()?;
        if let Some(record) = ledger.get(session, std::slice::from_ref(id))?.records.pop() {
            // A predecessor can time out the held projection and the owner
            // may retry it there. Neither action is permission to send the
            // original maintenance copy when the new image comes back.
            if record.state == InputState::InContext {
                return Ok(Some(Settlement::Delivered));
            }
            if record.attempt > 1
                || record.state.is_terminal()
                || record.details["maintenanceOperationId"] != json!(item.operation_id)
            {
                return Ok(Some(Settlement::Transferred));
            }
        }
    }
    if delivery.is_some() {
        return Ok(None);
    }
    let (_, queue) = repository.list(session)?;
    let expected = input.payload.pointer("/params/input").and_then(Value::as_array);
    Ok(queue.iter().any(|queued| {
        &queued.client_user_message_id == id && expected == Some(&queued.input)
    }).then_some(Settlement::Transferred))
}

fn release_final_reply(store: &Store, claim: &maintenance::inbox::Claim) -> anyhow::Result<()> {
    let repo = super::repository::management_v2_repository()?;
    if let Some(event) = release_final_reply_in(store, claim, repo)? {
        super::activity::record_activity_event(&event)?;
    }
    Ok(())
}

fn release_final_reply_in(
    store: &Store,
    claim: &maintenance::inbox::Claim,
    repo: &super::repository::EventRepository,
) -> anyhow::Result<Option<super::model::EventEnvelope>> {
    use maintenance::inbox::Settlement;
    let input = &claim.item.input;
    let mut event: super::model::PendingEvent = match serde_json::from_value(input.payload.clone()) {
        Ok(event) => event,
        Err(error) => {
            store.quarantine_completion(&claim.item, &error)?;
            return Ok(None);
        }
    };
    if event.cutex_session_id != input.recipient
        || super::native_events::final_reply_id(&event)?.as_deref() != Some(input.event_id.as_str())
    {
        store.quarantine_completion(&claim.item, &"final reply identity does not match the held event")?;
        return Ok(None);
    }
    let checkpoint = repo.checkpoint()?;
    if let Some(previous) = store.publication_checkpoint(claim, &checkpoint)? {
        reconcile_final_reply_from(store, claim, repo, previous)?;
        return Ok(None);
    }
    event.correlation.management_request_id = Some(input.event_id.clone());
    match repo.append(event) {
        Ok(envelope) => {
            store.settle_head(claim, Settlement::Delivered, Utc::now())?;
            Ok(Some(envelope))
        }
        Err(error) => {
            store.settle_head(claim, Settlement::OutcomeUnknown, Utc::now())?;
            Err(error)
        }
    }
}

fn reconcile_final_reply(store: &Store, claim: &maintenance::inbox::Claim) -> anyhow::Result<()> {
    let Some(checkpoint) = store.saved_publication_checkpoint(claim)? else {
        // No repository append can start without its saved probe.
        return store.settle_head(
            claim,
            maintenance::inbox::Settlement::ConfirmedNoWrite,
            Utc::now(),
        );
    };
    reconcile_final_reply_from(store, claim, super::repository::management_v2_repository()?, checkpoint)
}

fn reconcile_final_reply_from(
    store: &Store,
    claim: &maintenance::inbox::Claim,
    repo: &super::repository::EventRepository,
    checkpoint: super::model::EventCheckpoint,
) -> anyhow::Result<()> {
    use super::repository::{ReplayError, ReplayQuery};
    use maintenance::inbox::Settlement;
    let mut query = ReplayQuery {
        stream_id: Some(checkpoint.stream_id),
        after: checkpoint.cursor,
        limit: 128,
        cutex_session_id: Some(claim.item.input.recipient.clone()),
    };
    for _ in 0..8 {
        let page = match repo.page(query.clone()) {
            Ok(page) => page,
            Err(ReplayError::CursorExpired { .. } | ReplayError::StreamChanged { .. }) => {
                // Search the entire currently retained stream before retrying
                // a reply. A lost cursor alone says nothing about its event.
                query.stream_id = None;
                query.after = None;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        if page
            .events
            .iter()
            .any(|event| event.event_id == claim.item.input.event_id)
        {
            return store.settle_head(claim, Settlement::Delivered, Utc::now());
        }
        if !page.has_more {
            // The release worker is the only writer for this held identity.
            // A complete scan from the saved checkpoint proves no write.
            return store.settle_head(claim, Settlement::ConfirmedNoWrite, Utc::now());
        }
        let progress = super::model::EventCheckpoint {
            stream_id: page.stream_id,
            cursor: page.next_cursor,
            // Replay resumes by the last scanned cursor. The page's
            // checkpoint refers to the stream tail, beyond this page.
            sequence: 0,
        };
        query.stream_id = Some(progress.stream_id.clone());
        query.after = progress.cursor.clone();
        store.advance_publication_checkpoint(claim, &progress)?;
    }
    Ok(())
}

fn publish(last: &mut Option<u64>) -> anyhow::Result<()> {
    let Some(store) = Store::configured()? else {
        return Ok(());
    };
    let state = store.read()?;
    if *last == Some(state.revision) && state.pending_notices.is_empty() {
        return Ok(());
    }
    let repository = super::repository::management_v2_repository()?;
    use super::{
        model::EventCorrelation, server::append_cutex_event, services::HOST_EVENT_SESSION_ID,
    };
    if *last != Some(state.revision) {
        if let Some(operation) = state.operation {
            append_cutex_event(
                repository,
                HOST_EVENT_SESSION_ID,
                EventCorrelation::default(),
                CHANGED_EVENT,
                json!({
                    "hostId": operation.host_id, "operationId": operation.operation_id,
                    "revision": state.revision, "phase": operation.phase,
                }),
            )?;
        }
        *last = Some(state.revision);
    }
    // The journal participates in the predecessor snapshot. Keep pending
    // notices in the detached store if the selected journal can still be
    // rolled back. The fence orders pre-snapshot publication and its receipt.
    let Some(_publication) = store.try_dispatch_lock(false)? else {
        return Ok(());
    };
    let outbox = store.read()?;
    if outbox.operation.is_some_and(|operation| !operation.phase.terminal() && !matches!(operation.phase,
        maintenance::Phase::Preparing | maintenance::Phase::Draining | maintenance::Phase::Releasing)) {
        return Ok(());
    }
    let mut pending: Vec<_> = outbox.pending_notices.into_iter().collect();
    pending.sort_by_key(|(_, event)| event["revision"].as_u64().unwrap_or(0));
    for (id, payload) in pending {
        append_cutex_event(
            repository,
            HOST_EVENT_SESSION_ID,
            EventCorrelation {
                management_request_id: Some(id.clone()),
                ..EventCorrelation::default()
            },
            NOTICE_EVENT,
            payload,
        )?;
        store.update(|state| {
            state.acknowledge_notice(&id);
            Ok(())
        })?;
    }
    Ok(())
}

pub(super) fn is_path(path: &str) -> bool {
    path == PATH
        || path
            .strip_prefix(PATH)
            .is_some_and(|tail| tail.starts_with('/'))
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    path: &str,
    context: ManagementRequestContext,
) -> anyhow::Result<()> {
    let actor = Actor {
        kind: ActorKind::Owner,
        id: "owner".into(),
        display_name: "Owner".into(),
    };
    match dispatch(request, path, actor, context) {
        Ok((200, value)) => write_json_response(stream, 200, "OK", &value),
        Ok((status, value)) => write_json_response(stream, status, "Accepted", &value),
        Err(error) => {
            let unavailable = maintenance::unavailable();
            let error = error.downcast_ref::<Error>().unwrap_or(&unavailable);
            let status_text = match error.status {
                400 => "Bad Request",
                403 => "Forbidden",
                404 => "Not Found",
                409 => "Conflict",
                _ => "Service Unavailable",
            };
            write_json_response(
                stream,
                error.status,
                status_text,
                &json!({
                    "error": {"code": error.code, "message": error.message}
                }),
            )
        }
    }
}

fn body<T: DeserializeOwned>(request: &SimpleHttpRequest) -> anyhow::Result<T> {
    serde_json::from_slice(&request.body).map_err(|_| {
        Error::new(
            400,
            "invalid_request",
            "strict maintenance request required",
        )
        .into()
    })
}

fn dispatch(
    request: &SimpleHttpRequest,
    path: &str,
    actor: Actor,
    context: ManagementRequestContext,
) -> anyhow::Result<(u16, Value)> {
    let now = Utc::now();
    if request.method == "GET" && path == PATH {
        if let Err(error) = Store::check_configuration() {
            let state = maintenance::State::empty(&crate::platform::host::current_host_name());
            let mut status = maintenance::status(&state, &actor, None);
            status["configurationError"] = json!({
                "code": "maintenance_root_invalid",
                "message": format!("{error:#}"),
            });
            return Ok((200, status));
        }
        let store = Store::configured()?;
        let (state, supervisor) = match &store {
            Some(store) => (store.read()?, store.supervisor_status(now)?),
            None => (
                maintenance::State::empty(&crate::platform::host::current_host_name()),
                None,
            ),
        };
        let mut status = maintenance::status(&state, &actor, supervisor);
        if actor.kind == ActorKind::Owner && state.operation.as_ref().is_some_and(|op| op.owner_release_wait_timed_out) {
            if let Some(pid) = store.as_ref().and_then(|store| store.waiting_kit_launcher_pid().ok().flatten()) {
                status["operation"]["kitLauncherPid"] = json!(pid);
            }
        }
        return Ok((200, status));
    }
    let store = Store::configured()?.ok_or_else(maintenance::unavailable)?;
    if request.method == "GET" {
        if let Some(session) = path
            .strip_prefix("/v2/host/maintenance/receivers/")
            .and_then(super::server::decode_path_segment)
        {
            return Ok((200, receiver_evidence(&store, context, &session)?));
        }
    }
    if request.method == "POST" && path == OPERATIONS {
        let input = body(request)?;
        let receipt = store.update(|state| {
            let plans = maintenance::eligible_plans(store.supervisor_status(now)?);
            state.start(actor, input, &plans, now)
        })?;
        return Ok((202, json!(receipt)));
    }
    if request.method == "POST" {
        if let Some((id, reason)) = path
            .strip_prefix("/v2/host/maintenance/operations/")
            .and_then(|tail| tail.split_once('/'))
            .and_then(|(id, action)| {
                let reason = match action {
                    "abort" => maintenance::EmergencyRelease::OwnerAbort,
                    "force-release" => maintenance::EmergencyRelease::OwnerForceRelease,
                    _ => return None,
                };
                Some((Uuid::parse_str(id).ok()?, reason))
            })
        {
            let reason = store.update(|state| state.request_emergency_release(id, reason, now))?;
            return Ok((202, json!({"operationId":id,"emergencyRelease":reason})));
        }
        if let Some(id) = path
            .strip_prefix("/v2/host/maintenance/operations/")
            .and_then(|tail| tail.strip_suffix("/dispatch-interrupt"))
            .and_then(|id| Uuid::parse_str(id).ok())
        {
            let input: InterruptRequest = body(request)?;
            return Ok((
                200,
                dispatch_interrupt(&store, id, &input.request_id, context)?,
            ));
        }
        if let Some(id) = path
            .strip_prefix("/v2/host/maintenance/operations/")
            .and_then(|tail| tail.strip_suffix("/commands"))
            .and_then(|id| Uuid::parse_str(id).ok())
        {
            let input = body(request)?;
            let receipt = store.update(|state| state.command(actor, id, input, now))?;
            return Ok((202, json!(receipt)));
        }
    }
    if request.method == "PUT" {
        if let Some(id) = path
            .strip_prefix("/v2/host/maintenance/grants/")
            .filter(|id| !id.is_empty())
        {
            let input: maintenance::GrantChange = body(request)?;
            if !input.permissions.is_empty()
                && !crate::session::store::shared_session_row(id)?
                    .as_ref().is_some_and(|session| !crate::agent_management::agent_execution_blocked(session))
            {
                return Err(Error::new(404, "maintenance_session_unknown", "session does not exist or is retired").into());
            }
            let grant = store.update(|state| state.change_grant(id, input))?;
            return Ok((200, json!(grant)));
        }
    }
    Err(Error::new(404, "not_found", "maintenance route was not found").into())
}

fn receiver_evidence(
    store: &Store,
    context: ManagementRequestContext,
    session: &str,
) -> anyhow::Result<Value> {
    let unavailable = json!({"ready": false});
    let Some(operation) = store.read()?.operation.filter(|operation| {
        matches!(
            operation.phase,
            maintenance::Phase::Restoring | maintenance::Phase::Releasing
        ) && operation.restoration_cohort.contains(session)
    }) else {
        return Ok(unavailable);
    };
    let Some(observed) = (context.load_runtime_status)(session)
        .ok()
        .flatten()
        .filter(|row| {
            row.connected
                && row.cutex_session_id == session
                && row.resume_snapshot_observed_at.is_some()
        })
    else {
        return Ok(unavailable);
    };
    let Some(_binding) = crate::session::store::shared_session_row(session)
        .ok()
        .flatten()
        .filter(|row| {
            row.runtime_generation == observed.runtime_generation
                && row.app_server_thread_id() == Some(observed.thread_id.as_str())
                && !crate::agent_management::agent_execution_blocked(row)
        })
    else {
        return Ok(unavailable);
    };
    let Ok((queue_revision, _)) =
        super::user_input::user_input_repository().and_then(|repo| repo.list(session))
    else {
        return Ok(unavailable);
    };
    let Ok(journal) =
        super::repository::management_v2_repository().and_then(|repo| repo.checkpoint())
    else {
        return Ok(unavailable);
    };
    let unchanged = (context.load_runtime_status)(session)
        .ok()
        .flatten()
        .is_some_and(|row| {
            row.connected
                && row.runtime_generation == observed.runtime_generation
                && row.thread_id == observed.thread_id
        });
    if !unchanged {
        return Ok(unavailable);
    }
    Ok(json!({
        "ready": true,
        "operationId": operation.operation_id,
        "sessionId": session,
        "runtimeGeneration": observed.runtime_generation,
        "threadId": observed.thread_id,
        "resumeObservedAt": observed.resume_snapshot_observed_at,
        "queueRevision": queue_revision,
        "journal": journal,
    }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct InterruptRequest {
    request_id: String,
}

fn dispatch_interrupt(
    store: &Store,
    id: Uuid,
    request_id: &str,
    context: ManagementRequestContext,
) -> anyhow::Result<Value> {
    use maintenance::{InterruptClaim, InterruptState};
    // This lease keeps a pending native interrupt within the drain fence,
    // even if the target becomes idle while its response is in flight.
    let _lease = store
        .try_dispatch_lock(false)?
        .ok_or_else(maintenance::unavailable)?;
    let claim = store.update(|state| state.claim_interrupt(id, request_id))?;
    let result = match claim {
        InterruptClaim::Existing(state) => {
            if state == InterruptState::Sending {
                InterruptState::OutcomeUnknown
            } else {
                state
            }
        }
        InterruptClaim::Reserved(target) => {
            use super::model::EventCorrelation;
            let journal = (|| {
                super::server::append_cutex_event(
                    super::repository::management_v2_repository()?,
                    &target.session_id,
                    EventCorrelation {
                        management_request_id: Some(format!("maintenance-interrupt/{id}/{request_id}")),
                        ..EventCorrelation::default()
                    },
                    "cutex/runtime/maintenanceInterrupt",
                    json!({"operationId":id, "requestId":request_id,
                           "turnId":target.turn_id, "runtimeGeneration":target.generation}),
                )?;
                Ok::<_, anyhow::Error>(())
            })();
            if let Err(error) = journal {
                store.update(|state| state.finish_interrupt(id, request_id, InterruptState::Refused))?;
                return Err(error);
            }
            let native_request_id = format!("maintenance-{id}-{}", uuid::Uuid::new_v4());
            let response = (context.forward_native_request)(
                &target.session_id,
                json!({
                    "id": native_request_id,
                    "method": maintenance::INTERRUPT_FORWARD_METHOD,
                    "params": {"turnId": target.turn_id, "generation": target.generation},
                }),
            );
            let result = match response {
                Ok(response) if response.get("result").is_some() => InterruptState::Interrupted,
                Ok(response) if response["error"]["code"] == "maintenance_target_changed" => {
                    InterruptState::TargetChanged
                }
                Ok(_) => InterruptState::Refused,
                Err(ManagementNativeForwardError::StaleRuntimeGeneration { .. }) => {
                    InterruptState::TargetChanged
                }
                Err(ManagementNativeForwardError::BeforeForward(_)) => InterruptState::Refused,
                Err(_) => InterruptState::OutcomeUnknown,
            };
            store.update(|state| state.finish_interrupt(id, request_id, result))?;
            result
        }
    };
    Ok(json!({"requestId": request_id, "operationId": id, "status": result}))
}

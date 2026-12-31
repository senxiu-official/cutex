use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;

use super::{
    identity::{job_service_system_principal, JobServiceSystemPrincipal},
    job_completion::{completion_message_id, maintenance_identity, IncomingCompletion, SCHEMA_V2},
    model::{
        AgentBusEnvelopeKind, AgentBusMessage, JobServiceCompletionDisposition,
        JobServiceCompletionReceipt,
    },
    store::AgentBusState,
};
use crate::maintenance::{
    inbox::{Claim, Input, Settlement, Source},
    DispatchPermit, Phase, Store,
};
use crate::session::model::CutexSessionRecord;

pub(super) fn hold_job(incoming: &IncomingCompletion) -> anyhow::Result<()> {
    let Some(store) = Store::configured()? else {
        return Ok(());
    };
    let (event_id, recipient) = maintenance_identity(incoming)?;
    let received_at = Utc::now();
    store.hold_input(
        &Input {
            source: Source::JobCompletion,
            event_id: event_id.into(),
            recipient: recipient.into(),
            created_at: received_at,
            due_at: None,
            quota_window: None,
            payload: serde_json::to_value(incoming)?,
        },
        received_at,
    )?;
    // Keep the authenticated sender's retry until the canonical Job Service
    // repository has arrived at its own disposition.
    Ok(())
}

pub(crate) fn reserve_message(
    message: &AgentBusMessage,
    recipient: &str,
    generation: u64,
) -> anyhow::Result<Option<DispatchPermit>> {
    if message.to_cutex_session_id.as_deref() != Some(recipient) {
        return Ok(None);
    }
    let Some(store) = Store::configured()? else {
        return Ok(None);
    };
    if let Some(source) = ordinary_source(message) {
        return store.reserve_claimed_bus_message(
            source,
            recipient,
            generation,
            &message.id,
            Some(&ordinary_payload(message, recipient)?),
        );
    }
    let Some(event_id) = message.external_message_id.as_deref() else {
        return Ok(None);
    };
    if super::operation_notices::is_notice(message) && message.id == event_id {
        return store.reserve_claimed_bus_message(
            Source::OperationNotice,
            recipient,
            generation,
            event_id,
            Some(&notice_payload(message)),
        );
    }
    if super::quota_notice::is_notice(message) && message.id == event_id {
        super::quota_notice::model_text(message, recipient)?;
        return store.reserve_claimed_bus_message(
            Source::Quota,
            recipient,
            generation,
            event_id,
            Some(&serde_json::json!(message.content)),
        );
    }
    if message.sender_kind.is_alarm_system()
        && message.from == super::alarms::ALARM_SYSTEM_SENDER
        && message.id == event_id
    {
        if let Some(permit) = store.reserve_claimed_bus_message(
            Source::Alarm,
            recipient,
            generation,
            event_id,
            Some(&serde_json::json!(message.content)),
        )? {
            return Ok(Some(permit));
        }
        let Some(link) = super::alarms::queued_schedule_run(event_id, recipient, &message.content)?
        else {
            return Ok(None);
        };
        if crate::schedules::runtime::check_target(recipient).is_err() {
            return Ok(None);
        }
        return store.reserve_claimed_bus_message(
            link.source,
            recipient,
            generation,
            &link.occurrence,
            Some(&link.proof),
        );
    }
    if !message.sender_kind.is_job_service_system() || completion_message_id(event_id) != message.id
    {
        return Ok(None);
    }
    let Some(request) = canonical_request(message) else {
        return Ok(None);
    };
    store.reserve_claimed_bus_message(
        Source::JobCompletion,
        recipient,
        generation,
        event_id,
        Some(request),
    )
}

pub(in crate::agent_bus) fn notice_payload(message: &AgentBusMessage) -> serde_json::Value {
    serde_json::json!({"content": message.content, "control": message.control_payload})
}

fn ordinary_source(message: &AgentBusMessage) -> Option<Source> {
    if !message.sender_kind.is_agent()
        || message.kind != AgentBusEnvelopeKind::Message
        || super::operation_notices::is_notice(message)
        || super::quota_notice::is_notice(message)
    {
        return None;
    }
    if crate::app_server::bus_bridge::is_agent_management_message(message) {
        return Some(match message.control_type.as_deref() {
            Some(crate::agent_management::AGENT_MANAGEMENT_NOTICE_CONTROL_TYPE
                | crate::director_address::management::DIRECTOR_CHANGE_NOTICE_CONTROL_TYPE) =>
                Source::OtherNotice,
            _ => Source::AgentMessage,
        });
    }
    if super::claude_task::is_claude_task(message)
        || super::rename_notice::is_notice(message)
        || crate::services::change_notice::is_notice(message)
    {
        Some(Source::OtherNotice)
    } else if message.control_type.is_none() || super::peer_tell::is_peer_tell(message) {
        Some(Source::AgentMessage)
    } else {
        None
    }
}

fn ordinary_payload(
    message: &AgentBusMessage,
    recipient: &str,
) -> anyhow::Result<serde_json::Value> {
    // The volatile target registration changes across an online/restart.
    // The durable seat and remaining canonical envelope are the identity.
    let mut canonical = message.clone();
    canonical.to = recipient.into();
    Ok(serde_json::to_value(canonical)?)
}

pub(crate) fn ordinary_input(message: &AgentBusMessage) -> anyhow::Result<Option<Input>> {
    let Some(source) = ordinary_source(message) else {
        return Ok(None);
    };
    let Some(recipient) = message.to_cutex_session_id.as_deref() else {
        return Ok(None);
    };
    let Some(created_at) = i64::try_from(message.created_at_epoch_secs)
        .ok()
        .and_then(|sec| chrono::DateTime::from_timestamp(sec, 0))
    else {
        return Ok(None);
    };
    Ok(Some(Input {
        source,
        event_id: message.id.clone(),
        created_at,
        due_at: None,
        quota_window: None,
        payload: ordinary_payload(message, recipient)?,
        recipient: recipient.into(),
    }))
}

fn canonical_request(message: &AgentBusMessage) -> Option<&serde_json::Value> {
    let payload = message.control_payload.as_ref()?;
    match message.control_type.as_deref()? {
        SCHEMA_V2 => payload.get("request"),
        super::model::JOB_SERVICE_COMPLETION_SCHEMA => Some(payload),
        _ => None,
    }
}

pub fn annotate_delayed_message(
    message: &AgentBusMessage,
    recipient: &str,
    generation: u64,
    text: String,
) -> anyhow::Result<String> {
    let source = if message.sender_kind.is_alarm_system() {
        Source::Alarm
    } else if message.sender_kind.is_job_service_system() {
        Source::JobCompletion
    } else if super::operation_notices::is_notice(message) {
        Source::OperationNotice
    } else if super::quota_notice::is_notice(message) {
        Source::Quota
    } else if ordinary_source(message) == Some(Source::OtherNotice) {
        Source::OtherNotice
    } else {
        return Ok(text);
    };
    let Some(store) = Store::configured()? else {
        return Ok(text);
    };
    let Some(op) = store
        .read()?
        .operation
        .filter(|op| op.phase == Phase::Releasing)
    else {
        return Ok(text);
    };
    let event = if source == Source::OtherNotice {
        message.id.as_str()
    } else {
        let Some(event) = message.external_message_id.as_deref() else {
            return Ok(text);
        };
        event
    };
    let mut claim = store.claimed_input(op.operation_id, source, recipient, generation, event)?;
    if claim.is_none() && source == Source::Alarm {
        if let Some(link) = super::alarms::queued_schedule_run(event, recipient, &message.content)?
        {
            claim = store.claimed_input(
                op.operation_id,
                link.source,
                recipient,
                generation,
                &link.occurrence,
            )?;
        }
    }
    let delayed = claim.and_then(|input| input.delay_minutes(&op, Utc::now()));
    Ok(delayed_text(text, delayed))
}

fn delayed_text(text: String, delayed: Option<i64>) -> String {
    match delayed {
        Some(minutes) => format!("[maintenance_delayed delayMinutes={minutes}] Delivery was delayed by about {minutes} minutes for cutex maintenance.\n{text}"),
        None => text,
    }
}

#[test]
fn delay_annotation_preserves_original_text() {
    let original = "原文\n  line two";
    assert_eq!(delayed_text(original.into(), None), original);
    let annotated = delayed_text(original.into(), Some(8));
    let (header, body) = annotated.split_once('\n').unwrap();
    assert!(header.starts_with("[maintenance_delayed delayMinutes=8]"));
    assert_eq!(body, original);
}

pub fn reserve_current_message(
    message: &AgentBusMessage,
    recipient: &str,
    runtime: &str,
    thread: &str,
) -> anyhow::Result<Option<DispatchPermit>> {
    let Some(record) = live_recipient(recipient)? else {
        return Ok(None);
    };
    if record.app_server_thread_id() != Some(thread)
        || record.current_runtime_agent_id.as_deref() != Some(runtime)
    {
        return Ok(None);
    }
    reserve_message(message, recipient, record.runtime_generation)
}

pub(crate) fn live_recipient(recipient: &str) -> anyhow::Result<Option<Arc<CutexSessionRecord>>> {
    Ok(
        crate::session::store::shared_session_row(recipient)?.filter(|record| {
            record.current_runtime_agent_id.is_some()
                && record.app_server_thread_id().is_some()
                && !crate::agent_management::agent_execution_blocked(record)
        }),
    )
}

/// Used only after the source worker has verified its canonical message.
/// The exclusive dispatch fence makes the second read a no-native-send proof.
pub(crate) fn requeue_unsubmitted_message(
    store: &Store,
    repo: &crate::management::v2::agent_bus_state::AgentBusMessageRepository,
    claim: &Claim,
    message_id: &str,
) -> anyhow::Result<bool> {
    let recipient = &claim.item.input.recipient;
    let Some(record) = live_recipient(recipient)? else { return Ok(false); };
    store.requeue_if_generation_changed(claim, record.runtime_generation, || {
        Ok(repo.snapshot_by_message_id(message_id)?.is_some_and(|row| {
            row.to_cutex_session_id == *recipient
                && row.state == "pending"
                && !row.may_have_reached_runtime()
        }))
    })
}

pub(super) type Submit = fn(
    &Arc<Mutex<AgentBusState>>,
    &JobServiceSystemPrincipal,
    IncomingCompletion,
) -> anyhow::Result<JobServiceCompletionReceipt>;

pub(super) fn start_job_worker(
    state: Arc<Mutex<AgentBusState>>,
    submit: Submit,
) -> anyhow::Result<()> {
    if !crate::maintenance::is_configured() {
        return Ok(());
    }
    std::thread::Builder::new()
        .name("cutex-maintenance-bus-release".into())
        .spawn(move || {
            let mut cursor = 0;
            loop {
                if let Err(error) = release(&state, submit, &mut cursor) {
                    eprintln!("maintenance Agent Bus release: {error:#}");
                }
                std::thread::sleep(Duration::from_secs(1));
            }
        })?;
    Ok(())
}

fn release(
    state: &Arc<Mutex<AgentBusState>>,
    submit: Submit,
    cursor: &mut i64,
) -> anyhow::Result<()> {
    let Some(store) = Store::configured()? else {
        return Ok(());
    };
    let Some((scan, operation)) = store.begin_source_scan()? else {
        return Ok(());
    };
    collect_canonical(&store)?;
    if operation.phase != Phase::Releasing {
        return Ok(());
    }
    store.mark_release_scan(operation.operation_id, crate::maintenance::ReleaseScan::Bus)?;
    drop(scan);
    store.return_offline_source(Source::JobCompletion)?;
    store.return_offline_source(Source::AgentMessage)?;
    store.return_offline_source(Source::OtherNotice)?;
    let claims = store.unsettled_claims(operation.operation_id, *cursor, 16)?;
    *cursor = claims.last().map_or(0, |claim| claim.item.ordinal);
    for claim in claims {
        match claim.item.input.source {
            Source::JobCompletion => release_claim(&store, &claim, state, submit)?,
            Source::AgentMessage | Source::OtherNotice => reconcile_ordinary(&store, &claim)?,
            _ => {}
        }
    }
    let Some((item, record)) = store.ready_release_head(
        &operation,
        Utc::now(),
        &[Source::JobCompletion, Source::AgentMessage, Source::OtherNotice],
        |item| live_recipient(&item.input.recipient),
    )? else {
        return Ok(());
    };
    if let Some(claim) = store.claim_head(item, record.runtime_generation, Utc::now())? {
        if claim.item.input.source == Source::JobCompletion {
            release_claim(&store, &claim, state, submit)?;
        } else {
            reconcile_ordinary(&store, &claim)?;
            super::server::notify_agent_bus_message_available();
        }
    }
    Ok(())
}

fn collect_canonical(store: &Store) -> anyhow::Result<()> {
    let repository = crate::management::v2::agent_bus_state::agent_bus_message_repository()?;
    let mut pending = repository.pending_v2()?;
    pending.sort_by(|a, b| {
        let a = &a.canonical_envelope;
        let b = &b.canonical_envelope;
        (a.created_at_epoch_secs, &a.id).cmp(&(b.created_at_epoch_secs, &b.id))
    });
    let mut first_error = None;
    for record in pending {
        if let Err(error) = collect_one(store, &record) {
            crate::management::v2::agent_bus_state::log_isolated_bus_row(&record.canonical_envelope.id, None, "maintenance");
            first_error.get_or_insert(error);
        }
    }
    // Do not mark a maintenance scan complete after a failed durable hold.
    first_error.map_or(Ok(()), Err)
}

fn collect_one(store: &Store, record: &crate::management::v2::agent_bus_state::PendingAgentBusMessage) -> anyhow::Result<()> {
    let message = &record.canonical_envelope;
    let recipient = &record.target_cutex_session_id;
    if message.to_cutex_session_id.as_deref() != Some(recipient.as_str()) {
        return Ok(());
    }
    if let Some(input) = ordinary_input(message)? {
        store.hold_input(&input, Utc::now())?;
        return Ok(());
    }
    let source_event = if super::operation_notices::is_notice(message) {
        Some((
            Source::OperationNotice,
            message.id.clone(),
            notice_payload(message),
        ))
    } else if message.sender_kind.is_job_service_system() {
        canonical_request(message).and_then(|payload| {
            let event = message.external_message_id.as_deref()?;
            (completion_message_id(event) == message.id)
                .then(|| (Source::JobCompletion, event.into(), payload.clone()))
        })
    } else {
        None
    };
    let Some((source, event_id, payload)) = source_event else {
        return Ok(());
    };
    let Some(created_at) = i64::try_from(message.created_at_epoch_secs)
        .ok()
        .and_then(|secs| chrono::DateTime::from_timestamp(secs, 0))
    else {
        return Ok(());
    };
    store.hold_input(
        &Input {
            source,
            event_id,
            recipient: recipient.clone(),
            created_at,
            due_at: None,
            quota_window: None,
            payload,
        },
        Utc::now(),
    )?;
    Ok(())
}

fn reconcile_ordinary(store: &Store, claim: &Claim) -> anyhow::Result<()> {
    let input = &claim.item.input;
    let repo = crate::management::v2::agent_bus_state::agent_bus_message_repository()?;
    let Some(snapshot) = repo.snapshot_by_message_id(&input.event_id)? else {
        return store.settle_head(claim, Settlement::OutcomeUnknown, Utc::now());
    };
    let message = repo.canonical_message(&input.event_id)?;
    let settlement = if snapshot.to_cutex_session_id != input.recipient
        || ordinary_payload(&message, &input.recipient)? != input.payload
    {
        Settlement::OutcomeUnknown
    } else {
        match snapshot.state.as_str() {
            "delivered" => Settlement::Delivered,
            "failed" | "discarded" | "quarantined" | "stale_held" => Settlement::Transferred,
            _ => return requeue_unsubmitted_message(store, repo, claim, &input.event_id).map(drop),
        }
    };
    store.settle_head(claim, settlement, Utc::now())
}

fn release_claim(
    store: &Store,
    claim: &Claim,
    state: &Arc<Mutex<AgentBusState>>,
    submit: Submit,
) -> anyhow::Result<()> {
    let input = &claim.item.input;
    let repository = crate::management::v2::agent_bus_state::agent_bus_message_repository()?;
    let id = completion_message_id(&input.event_id);
    if let Some(receipt) = repository.snapshot_by_message_id(&id)? {
        let message = repository.canonical_message(&id)?;
        if receipt.to_cutex_session_id != input.recipient
            || canonical_request(&message) != Some(&input.payload)
        {
            store.settle_head(claim, Settlement::OutcomeUnknown, Utc::now())?;
        } else if receipt.state == "delivered" {
            store.settle_head(claim, Settlement::Delivered, Utc::now())?;
        } else if receipt.state == "failed" {
            store.settle_head(claim, Settlement::Transferred, Utc::now())?;
        } else {
            requeue_unsubmitted_message(store, repository, claim, &id)?;
        }
        return Ok(());
    }
    let Some(record) = live_recipient(&input.recipient)? else {
        return Ok(());
    };
    let Some(_permit) = store.reserve_claimed_bus_message(
        Source::JobCompletion,
        &input.recipient,
        record.runtime_generation,
        &input.event_id,
        None,
    )?
    else {
        return Ok(());
    };
    // The canonical Job write is idempotent by event ID and payload. Only a
    // subsequently committed native receipt can count as delivered.
    let payload = serde_json::from_value(input.payload.clone())?;
    let result = submit(state, &job_service_system_principal(), payload)?;
    if result.error_code.as_deref() == Some("event_conflict") {
        store.settle_head(claim, Settlement::OutcomeUnknown, Utc::now())?;
    } else if result.disposition == JobServiceCompletionDisposition::NotFound {
        store.settle_head(claim, Settlement::ConfirmedNoWrite, Utc::now())?;
    }
    Ok(())
}

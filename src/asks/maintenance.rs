//! Release delegation deliveries through the existing result-event receipt path.

use chrono::{DateTime, Utc};
use serde_json::json;

use super::{
    delivery,
    model::{DeliveryRecord, DeliveryState},
    returns::{self, MaintenanceScope},
    scheduler::{AskRuntime, SchedulerWorld, TickReport},
    store::AskStore,
};
use crate::maintenance::{
    inbox::{Claim, Input, Settlement, Source},
    Phase, Store,
};

pub fn tick(
    world: &dyn SchedulerWorld,
    runtime: &dyn AskRuntime,
    asks: &AskStore,
    now: DateTime<Utc>,
    receipt_cursor: &mut i64,
) -> anyhow::Result<()> {
    let Some(store) = Store::configured()? else {
        return Ok(());
    };
    let Some((scan, op)) = store.begin_source_scan()? else {
        return Ok(());
    };
    let state = asks.shared()?;
    let ids = delivery::in_creation_order(
        &state,
        state
            .deliveries
            .values()
            .filter(|row| {
                !row.passive
                    && (delivery::actionable(&state, row)
                        || row.state == DeliveryState::QueuedAsEvent)
            })
            .map(|row| row.delivery_id.clone())
            .collect(),
    );
    for id in ids {
        let Some(row) = state.deliveries.get(&id) else {
            continue;
        };
        let Some(recipient) = delivery::recipient(&state, row) else {
            continue;
        };
        store.hold_input(
            &Input {
                source: Source::DelegationResult,
                event_id: id,
                recipient,
                created_at: super::parse_time(&row.created_at).unwrap_or(now),
                due_at: None,
                quota_window: None,
                payload: identity(row),
            },
            now,
        )?;
    }
    drop(state);
    if op.phase != Phase::Releasing {
        return Ok(());
    }
    store.mark_release_scan(
        op.operation_id,
        crate::maintenance::ReleaseScan::Delegations,
    )?;
    drop(scan);
    store.return_offline_source(Source::DelegationResult)?;
    let claims = store.unsettled_claims(op.operation_id, *receipt_cursor, 16)?;
    *receipt_cursor = claims.last().map_or(0, |claim| claim.item.ordinal);
    for claim in claims
        .into_iter()
        .filter(|claim| claim.item.input.source == Source::DelegationResult)
    {
        release(world, runtime, asks, &store, &claim)?;
    }
    let Some((item, status)) =
        store.ready_release_head(&op, Utc::now(), &[Source::DelegationResult], |item| {
            let status = runtime.target_status(&item.input.recipient);
            Ok(status.online.then_some(status))
        })?
    else {
        return Ok(());
    };
    if let Some(claim) = store.claim_head(item, status.runtime_generation, Utc::now())? {
        release(world, runtime, asks, &store, &claim)?;
    }
    Ok(())
}

fn identity(row: &DeliveryRecord) -> serde_json::Value {
    json!({"askId":row.ask_id,"refId":row.ref_id,"kind":row.kind})
}

fn release(
    world: &dyn SchedulerWorld,
    runtime: &dyn AskRuntime,
    asks: &AskStore,
    store: &Store,
    claim: &Claim,
) -> anyhow::Result<()> {
    if let Some(settlement) = receipt(asks, claim)? {
        return store.settle_head(claim, settlement, Utc::now());
    }
    let input = &claim.item.input;
    let status = runtime.target_status(&input.recipient);
    if !status.online {
        return Ok(());
    }
    let Some(_permit) = store.reserve_claimed_bus_message(
        Source::DelegationResult,
        &input.recipient,
        status.runtime_generation,
        &input.event_id,
        None,
    )?
    else {
        return Ok(());
    };
    let scope = MaintenanceScope {
        recipient: &input.recipient,
        delivery_id: &input.event_id,
        generation: status.runtime_generation,
    };
    let mut report = TickReport::default();
    returns::admit_events_in_scope(world, runtime, asks, &mut report, Utc::now(), Some(scope))?;
    for id in report.released {
        crate::management::v2::admission::changed(&id);
    }
    if let Some(settlement) = receipt(asks, claim)? {
        store.settle_head(claim, settlement, Utc::now())?;
    }
    Ok(())
}

fn receipt(asks: &AskStore, claim: &Claim) -> anyhow::Result<Option<Settlement>> {
    let input = &claim.item.input;
    asks.inspect(|state| {
        let Some(row) = state.deliveries.get(&input.event_id) else {
            return None;
        };
        if identity(row) != input.payload {
            return Some(Settlement::OutcomeUnknown);
        }
        let routed = delivery::recipient(state, row);
        let was_routed_here = row.routed_to.as_deref() == Some(input.recipient.as_str())
            || routed.as_deref() == Some(input.recipient.as_str());
        let event = row.event_id.as_deref().and_then(|id| state.events.get(id));
        if row.state == DeliveryState::Acknowledged
            && event.is_some_and(|event| {
                event.acknowledged && event.cutex_session_id == input.recipient
            })
        {
            return Some(Settlement::Delivered);
        }
        if row.passive
            || matches!(
                row.state,
                DeliveryState::Acknowledged | DeliveryState::ClaimedByWait
            )
            || (row.state == DeliveryState::Pending && !was_routed_here)
            || (row.state == DeliveryState::QueuedAsEvent && returns::native_held(row).is_some())
        {
            return Some(Settlement::Transferred);
        }
        None
    })
}

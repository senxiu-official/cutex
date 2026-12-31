//! Write-ahead publication record across the ask and Bus transactions.

use super::{reserve_results_with_budget, AutomaticInputQueue, PreparedResult, BATCH_ID_PREFIX};
use crate::app_server::external_input::{
    automatic_batch::{Batch, STATUS_METHOD, SUBMIT_METHOD},
    busy_refusal_reason, Delivery, DeliveryState, Envelope, ProcessingState, ProcessingStatus, Response, Status,
};
use crate::asks::{
    delivery,
    model::EventOutboxRecord,
    store::{AskState, AskStore},
};
use crate::management::v2::{agent_bus_state::AgentBusMessageRepository, hot_store, user_input};
use anyhow::{ensure, Context};
use chrono::{DateTime, Utc};
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;

const PLANNED: i64 = 0;
const SENDING: i64 = 1;
const ABORTING: i64 = 2;
const RECONCILING: i64 = 3;

// Receipt status may repair adapter state, so it stays under the operation
// lane. One failing binding backs off across all of its durable batches.
#[derive(Default)]
struct ReceiptBackoff {
    failures: u8,
    retry_at: Option<DateTime<Utc>>,
}

impl ReceiptBackoff {
    fn failed(&mut self, now: DateTime<Utc>) {
        self.failures = self.failures.saturating_add(1).min(3);
        self.retry_at = Some(now + chrono::Duration::seconds(1 << self.failures));
    }
}

type ReceiptBinding = (std::path::PathBuf, String, String, u64);

fn receipt_backoffs() -> &'static std::sync::Mutex<std::collections::HashMap<ReceiptBinding, ReceiptBackoff>> {
    static BACKOFFS: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<ReceiptBinding, ReceiptBackoff>>> =
        std::sync::OnceLock::new();
    BACKOFFS.get_or_init(Default::default)
}

fn receipt_ready(binding: &ReceiptBinding, now: DateTime<Utc>) -> bool {
    let backoffs = receipt_backoffs().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    backoffs.get(binding).and_then(|backoff| backoff.retry_at).is_none_or(|retry_at| retry_at <= now)
}

fn record_receipt_probe(binding: &ReceiptBinding, now: DateTime<Utc>, success: bool) {
    let mut backoffs = receipt_backoffs().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if success {
        backoffs.remove(binding);
    } else {
        let stale = now - chrono::Duration::minutes(1);
        backoffs.retain(|_, backoff| backoff.retry_at.is_some_and(|at| at >= stale));
        backoffs.entry(binding.clone()).or_default().failed(now);
    }
}

fn probe_receipt(
    binding: &ReceiptBinding,
    batch: &Batch,
    now: DateTime<Utc>,
    request: &mut impl FnMut(&str, Value) -> anyhow::Result<Value>,
) -> anyhow::Result<Vec<Status>> {
    let started = std::time::Instant::now();
    let result = request(STATUS_METHOD, batch.status_params())
        .and_then(|reply| batch.validate_status(reply));
    let finished = now + chrono::Duration::from_std(started.elapsed()).unwrap_or_default();
    record_receipt_probe(binding, finished, result.is_ok());
    result
}


#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Origin {
    Result(PreparedResult),
    Bus { canonical_digest: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub envelope: Envelope,
    pub origin: Origin,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Publication {
    pub id: String,
    pub session: String,
    pub window_id: i64,
    pub members: Vec<Member>,
    pub trigger: Option<String>,
    pub notes_at_start: bool,
    #[serde(default)]
    pub rides_start: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_budget: Option<ResultBudget>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultBudget {
    pub domain: String,
    pub limit: usize,
    pub at: DateTime<Utc>,
}

impl Publication {
    fn results(&self) -> impl Iterator<Item = &PreparedResult> {
        self.members
            .iter()
            .filter_map(|member| match &member.origin {
                Origin::Result(result) => Some(result),
                Origin::Bus { .. } => None,
            })
    }

    fn result_event<'a>(
        &self,
        state: &'a AskState,
        result: &PreparedResult,
    ) -> Option<&'a EventOutboxRecord> {
        let source_id = &result.source.delivery_id;
        let delivery = state.deliveries.get(source_id)?;
        let event = state.events.get(delivery.event_id.as_deref()?)?;
        (delivery.ask_id == result.source.ask_id
            && event.cutex_session_id == self.session
            && event.automatic_batch_id.as_deref() == Some(self.id.as_str())
            && event.native_message_id == result.native_message_id
            && event.delivery_ids.len() == 1
            && &event.delivery_ids[0] == source_id)
            .then_some(event)
    }

    fn batch(&self) -> anyhow::Result<Batch> {
        ensure!(
            self.id.starts_with(BATCH_ID_PREFIX) && !self.session.is_empty(),
            "automatic publication identity is invalid"
        );
        ensure!(
            !self.rides_start || (self.notes_at_start && self.trigger.is_none()),
            "a startup publication cannot start a turn"
        );
        for member in &self.members {
            ensure!(
                member.envelope.owner_id == self.session,
                "automatic member recipient changed"
            );
            match &member.origin {
                Origin::Result(result) => {
                    ensure!(
                        self.trigger.is_some() || self.rides_start,
                        "automatic results require a trigger"
                    );
                    ensure!(
                        result.native_message_id == member.envelope.message.id,
                        "automatic result envelope identity changed"
                    );
                }
                Origin::Bus { canonical_digest } => ensure!(
                    !canonical_digest.is_empty(),
                    "automatic bus member lacks canonical identity"
                ),
            }
        }
        let batch = Batch::new(
            self.members.iter().map(|m| m.envelope.clone()).collect(),
            self.trigger.clone(),
        )?;
        batch.with_notes_at_start(self.notes_at_start)
    }

    fn waits_for_independent_boundary(&self, statuses: &[Status]) -> bool {
        self.trigger.is_none() && statuses.iter().all(|status| {
            status.processing.state != ProcessingState::Held && matches!(
                status.delivery_state,
                DeliveryState::Pending | DeliveryState::ContextPersisted
            )
        })
    }
}

/// Statuses of a replaced batch from the receipts its own generation left
/// in the Claude adapter's durable store (`durable_receipts`), validated as
/// a status reply of the original binding would be. `None` without any
/// receipt, outside Claude, for another thread, or when anything mismatches.
/// The caller holds the session's input lane: the whole batch is one read
/// (one connection, one transaction, one bounded lock wait).
fn durable_statuses(plan: &Publication) -> Option<Vec<Status>> {
    let first = &plan.members.first()?.envelope;
    let adapter = super::durable_receipts::ClaudeAdapter::current(&plan.session).ok()??;
    if adapter.thread != first.thread_id || adapter.generation <= first.runtime_generation {
        return None;
    }
    let batch = plan.batch().ok()?;
    let messages: Vec<&str> = plan.members.iter().map(|member| member.envelope.message.id.as_str()).collect();
    let stored = adapter.old_receipts(first.runtime_generation, &messages).ok()?;
    let statuses: Vec<Status> = plan.members.iter().zip(stored).map(|(member, stored)| {
        let envelope = &member.envelope;
        let receipt = stored
            .filter(|(stored, _)| super::durable_receipts::same_envelope(stored, envelope))
            .map(|(_, receipt)| receipt);
        Status {
            message_id: envelope.message.id.clone(),
            semantic_sha256: envelope.semantic_sha256.clone(),
            delivery_state: if receipt.is_some() { DeliveryState::ContextPersisted } else { DeliveryState::Unknown },
            receipt,
            processing: ProcessingStatus { state: ProcessingState::None, attempt_id: None, reason: None },
        }
    }).collect();
    if statuses.iter().all(|status| status.receipt.is_none()) {
        return None;
    }
    let reply = Response {
        version: 1, owner_id: first.owner_id.clone(), thread_id: first.thread_id.clone(),
        runtime_generation: first.runtime_generation, statuses,
    };
    let statuses = batch.validate_status(serde_json::to_value(reply).ok()?).ok()?;
    adapter.unchanged(&plan.session).ok()?.then_some(statuses)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    NoPublication,
    Held,
    Unsent,
    Pending,
    WaitingForStart,
    Settled,
}

impl AutomaticInputQueue {
    /// Select one bounded prefix in the receiving lane. The builder may
    /// exclude a source that is independently held or no longer eligible.
    pub fn plan(
        &self,
        session: &str,
        candidates: &[super::Candidate],
        wait: Option<std::time::Duration>,
        active: bool,
        takes_soon: bool,
        now: DateTime<Utc>,
        build: impl FnMut(&super::Candidate) -> anyhow::Result<Option<Member>>,
    ) -> anyhow::Result<Option<Publication>> {
        self.plan_for_boundary(
            session,
            candidates,
            wait,
            active,
            takes_soon,
            now,
            None,
            crate::app_server::pre_turn_notes::Budget::default(),
            build,
        )
    }

    pub fn plan_for_boundary(
        &self,
        session: &str,
        candidates: &[super::Candidate],
        wait: Option<std::time::Duration>,
        active: bool,
        takes_soon: bool,
        now: DateTime<Utc>,
        startup: Option<crate::app_server::pre_turn_notes::Budget>,
        passive: crate::app_server::pre_turn_notes::Budget,
        mut build: impl FnMut(&super::Candidate) -> anyhow::Result<Option<Member>>,
    ) -> anyhow::Result<Option<Publication>> {
        self.plan_prefix_for_boundary(
            session,
            candidates,
            wait,
            active,
            takes_soon,
            false,
            now,
            startup,
            passive,
            |candidate| build(candidate).map(std::ops::ControlFlow::Continue),
        )
    }

    /// Keep already verified members when a source's eligibility is uncertain.
    /// A break keeps that source and all successors for a later pass.
    pub fn plan_prefix_for_boundary(
        &self,
        session: &str,
        candidates: &[super::Candidate],
        wait: Option<std::time::Duration>,
        active: bool,
        takes_soon: bool,
        pausing_tells: bool,
        now: DateTime<Utc>,
        startup: Option<crate::app_server::pre_turn_notes::Budget>,
        mut passive: crate::app_server::pre_turn_notes::Budget,
        mut build: impl FnMut(
            &super::Candidate,
        ) -> anyhow::Result<std::ops::ControlFlow<(), Option<Member>>>,
    ) -> anyhow::Result<Option<Publication>> {
        use crate::app_server::external_input::{automatic_batch, Delivery};
        if candidates.is_empty() {
            super::hot_store::automatic_input_order::clear_window(&self.database, session)?;
            return Ok(None);
        }
        let selected_wakes = active && !pausing_tells && candidates.iter().any(|item| item.skip_wait);
        // An explicit selection bypasses the collecting window. It must not
        // consume the existing deadline for unrelated inputs.
        let window = (!selected_wakes).then(|| self.window(session, candidates, wait)).transpose()?;
        if active
            && (!takes_soon || (!pausing_tells && window.as_ref()
                .is_some_and(|window| window.readiness(true, now, false) == super::Readiness::Wait)))
        {
            return Ok(None);
        }
        let mut trigger = None;
        let mut members = Vec::new();
        let mut bytes = automatic_batch::MAX_BYTES;
        if let Some(startup) = startup {
            passive.notes = passive.notes.min(startup.notes);
            passive.bytes = passive.bytes.min(startup.bytes);
        }
        let mut blocked = None;
        for (index, candidate) in candidates.iter().enumerate() {
            if selected_wakes && !candidate.skip_wait { continue; }
            if candidate.source == super::Source::Bus
                && crate::member_requests::is_director_wake_id(&candidate.id)
                && (startup.is_some() || (active && !candidate.skip_wait)) {
                continue;
            }
            if passive.notes == 0 && !candidate.may_wake {
                blocked = Some(index);
                break;
            }
            let mut member = match build(candidate)? {
                std::ops::ControlFlow::Continue(Some(member)) => member,
                std::ops::ControlFlow::Continue(None) => continue,
                std::ops::ControlFlow::Break(()) => break,
            };
            // An image waits for the next turn. Leave it pending while
            // ordinary text can still arrive at a busy step.
            if active && !member.envelope.message.images.is_empty() {continue;}
            let wakes = startup.is_none() && trigger.is_none() && candidate.may_wake;
            member.envelope.message.delivery = match (wakes, active) {
                (true, true) => Delivery::Soon,
                (true, false) => Delivery::AfterTurn,
                _ => Delivery::Passive,
            };
            member.envelope.semantic_sha256 = member.envelope.digest();
            member.envelope.validate()?;
            let size = serde_json::to_vec(&member.envelope)?.len();
            if !wakes {
                if passive.notes == 0 || passive.bytes < size {
                    blocked = Some(index);
                    break;
                }
                passive.notes -= 1;
                passive.bytes -= size;
            }
            let Some(remaining) = bytes.checked_sub(size) else {
                break;
            };
            bytes = remaining;
            if wakes {
                trigger = Some(member.envelope.message.id.clone());
            }
            members.push(member);
            if members.len() == automatic_batch::MAX_MEMBERS {
                break;
            }
        }
        if !active && startup.is_none() && trigger.is_none() {
            if let Some(index) = blocked {
                for candidate in candidates[index + 1..].iter().filter(|item| item.may_wake) {
                    let mut member = match build(candidate)? {
                        std::ops::ControlFlow::Continue(Some(member)) => member,
                        std::ops::ControlFlow::Continue(None) => continue,
                        std::ops::ControlFlow::Break(()) => break,
                    };
                    member.envelope.message.delivery = Delivery::AfterTurn;
                    member.envelope.semantic_sha256 = member.envelope.digest();
                    member.envelope.validate()?;
                    if serde_json::to_vec(&member.envelope)?.len() > automatic_batch::MAX_BYTES {
                        continue;
                    }
                    trigger = Some(member.envelope.message.id.clone());
                    members = vec![member];
                    break;
                }
            }
        }
        if members.is_empty() {
            return Ok(None);
        }
        if startup.is_none()
            && trigger.is_none()
            && members
                .iter()
                .any(|m| matches!(m.origin, Origin::Result(_)))
        {
            return Ok(None);
        }
        Ok(Some(Publication {
            id: format!("{BATCH_ID_PREFIX}{}", uuid::Uuid::new_v4()),
            session: session.into(),
            window_id: window.map_or(0, |window| window.id),
            notes_at_start: trigger.is_none() && !active,
            rides_start: startup.is_some(),
            members,
            trigger,
            result_budget: None,
        }))
    }

    /// Persist the exact ordered members and envelopes before either source
    /// store claims them. The same identity can be retried with identical data.
    pub fn stage(&self, plan: &Publication) -> anyhow::Result<()> {
        plan.batch()?;
        let mut db = hot_store::connection(&self.database)?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<(String, Vec<u8>)> = tx
            .query_row(
                "SELECT batch,plan FROM automatic_input_publications WHERE batch=?1 OR (session=?2 AND phase<>?3)
                ORDER BY batch<>?1 LIMIT 1",
                params![plan.id, plan.session, RECONCILING],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let bytes = serde_json::to_vec(plan)?;
        if let Some((batch, prior)) = existing {
            ensure!(
                batch == plan.id && prior == bytes,
                "automatic publication already staged"
            );
        } else {
            let binding = &plan.members[0].envelope;
            tx.execute("INSERT INTO automatic_input_publications(session,batch,thread,generation,plan,phase) VALUES (?1,?2,?3,?4,?5,?6)",
                params![plan.session, plan.id, binding.thread_id, binding.runtime_generation.to_string(), bytes, PLANNED])?;
        }
        tx.commit()?;
        Ok(())
    }

    fn staged(&self, session: &str) -> anyhow::Result<Option<(Publication, i64)>> {
        let row: Option<(Vec<u8>, i64)> = hot_store::with_cached_reader(&self.database, |db| {
            if !hot_store::table_exists(db, "automatic_input_publications")? {
                return Ok(None);
            }
            let mut query = db.prepare_cached(
                "SELECT plan,phase FROM automatic_input_publications WHERE session=?1 AND phase<>?2",
            )?;
            Ok(query.query_row(params![session, RECONCILING], |r| Ok((r.get(0)?, r.get(1)?))).optional()?)
        })?;
        row.map(|(bytes, phase)| Ok((serde_json::from_slice(&bytes)?, phase)))
            .transpose()
    }

    fn change_phase(&self, plan: &Publication, from: i64, to: i64) -> anyhow::Result<bool> {
        let db = hot_store::connection(&self.database)?;
        Ok(db.execute(
            "UPDATE automatic_input_publications SET phase=?1
            WHERE session=?2 AND batch=?3 AND phase=?4",
            params![to, plan.session, plan.id, from],
        )? == 1)
    }

    fn finish_publication(&self, plan: &Publication, phase: i64) -> anyhow::Result<()> {
        let mut db = hot_store::connection(&self.database)?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if tx.execute(
            "DELETE FROM automatic_input_publications WHERE session=?1 AND batch=?2 AND phase=?3",
            params![plan.session, plan.id, phase],
        )? == 1
            && phase == SENDING
            && plan.window_id != 0
        {
            tx.execute(
                "DELETE FROM automatic_input_windows WHERE session=?1 AND id=?2",
                params![plan.session, plan.window_id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    fn detach(&self, plan: &Publication) -> anyhow::Result<bool> {
        let mut db = hot_store::connection(&self.database)?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = tx.execute(
            "UPDATE automatic_input_publications SET phase=?1 WHERE batch=?2 AND phase=?3",
            params![RECONCILING, plan.id, SENDING],
        )? == 1;
        if changed && plan.window_id != 0 {
            tx.execute(
                "DELETE FROM automatic_input_windows WHERE session=?1 AND id=?2",
                params![plan.session, plan.window_id],
            )?;
        }
        tx.commit()?;
        Ok(changed)
    }

    fn next_reconciliation(
        &self,
        session: &str,
        thread: &str,
        generation: u64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<Option<Publication>> {
        let bytes: Option<Vec<u8>> = hot_store::with_cached_reader(&self.database, |db| {
            if !hot_store::table_exists(db, "automatic_input_publications")? {
                return Ok(None);
            }
            let mut query = db.prepare_cached(
                "SELECT plan FROM automatic_input_publications WHERE session=?1 AND thread=?2
             AND generation=?3 AND phase=?4 AND next_check_ms<=?5
             ORDER BY next_check_ms,rowid LIMIT 1",
            )?;
            Ok(query.query_row(
                params![session, thread, generation.to_string(), RECONCILING, now.timestamp_millis()],
                |row| row.get(0),
            ).optional()?)
        })?;
        bytes
            .map(|bytes| Ok(serde_json::from_slice(&bytes)?))
            .transpose()
    }

    fn retire_replaced_publication(
        &self,
        store: &AskStore,
        bus: &AgentBusMessageRepository,
        plan: &Publication,
        phase: i64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        let generation = plan.members[0].envelope.runtime_generation;
        // Before retiring, confirm what the replaced generation durably
        // persisted (read-only; the session lane is held, no Ask or Bus write
        // lock is). Settled members are then skipped by the holds below.
        if let Some(statuses) = durable_statuses(plan) {
            if let Err(error) = self.settle(store, bus, plan, &statuses, now) {
                eprintln!("automatic input: durable receipts of replaced batch {} not settled: {error:#}", plan.id);
            }
        }
        let asks: Vec<_> = plan
            .results()
            .map(|result| result.source.ask_id.as_str())
            .collect();
        if !asks.is_empty() {
            store.with_records(&asks, |state| {
                let events: Vec<_> = plan
                    .results()
                    .filter_map(|result| plan.result_event(state, result))
                    .map(|event| event.event_id.clone())
                    .collect();
                crate::asks::returns::release_settled_replaced_leases(state, &plan.session, &events);
                crate::asks::returns::hold_replaced_automatic_results(
                    state,
                    &plan.session,
                    &events,
                    generation,
                    now,
                )
            })?;
        }
        for member in &plan.members {
            if matches!(member.origin, Origin::Bus { .. }) {
                bus.hold_replaced_automatic(&plan.session, &plan.id, &member.envelope)?;
            }
        }
        self.finish_publication(plan, phase)
    }

    fn retire_old_reconciliation(
        &self,
        store: &AskStore,
        bus: &AgentBusMessageRepository,
        session: &str,
        thread: &str,
        generation: u64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        let bytes: Option<Vec<u8>> = hot_store::with_cached_reader(&self.database, |db| {
            if !hot_store::table_exists(db, "automatic_input_publications")? {
                return Ok(None);
            }
            let mut query = db.prepare_cached(
                "SELECT plan FROM automatic_input_publications WHERE session=?1 AND phase=?2
            AND (thread<>?3 OR generation<>?4) LIMIT 1",
            )?;
            Ok(query.query_row(
                params![session, RECONCILING, thread, generation.to_string()],
                |row| row.get(0),
            ).optional()?)
        })?;
        if let Some(bytes) = bytes {
            let plan = serde_json::from_slice(&bytes)?;
            self.retire_replaced_publication(store, bus, &plan, RECONCILING, now)?;
        }
        Ok(())
    }

    fn reconcile_one(
        &self,
        store: &AskStore,
        bus: &AgentBusMessageRepository,
        plan: &Publication,
        binding: &ReceiptBinding,
        now: DateTime<Utc>,
        request: &mut impl FnMut(&str, Value) -> anyhow::Result<Value>,
    ) -> anyhow::Result<()> {
        if self.disposed_members(bus, plan)?.len() == plan.members.len() {
            return self.finish_publication(plan, RECONCILING);
        }
        let db = hot_store::connection(&self.database)?;
        db.execute(
            "UPDATE automatic_input_publications SET next_check_ms=?1 WHERE batch=?2 AND phase=?3",
            params![
                now.timestamp_millis().saturating_add(2_000),
                plan.id,
                RECONCILING
            ],
        )?;
        drop(db);
        let batch = plan.batch()?;
        let statuses = probe_receipt(binding, &batch, now, request)?;
        self.observe_waiting_notes(bus, plan, &statuses)?;
        if self.settle(store, bus, plan, &statuses, now)? {
            self.finish_publication(plan, RECONCILING)?;
        }
        Ok(())
    }

    fn observe_waiting_notes(
        &self,
        bus: &AgentBusMessageRepository,
        plan: &Publication,
        statuses: &[Status],
    ) -> anyhow::Result<()> {
        // A trigger's companions are reserved to that trigger in the runtime.
        // Only a standalone passive batch can ride an independent owner turn.
        if plan.trigger.is_none() {
            let batch_accepted = plan.waits_for_independent_boundary(statuses);
            for (member, status) in plan.members.iter().zip(statuses) {
                if matches!(&member.origin, Origin::Bus { .. }) && status.receipt.is_none() {
                    bus.observe_ordered_note(&plan.id, &member.envelope, status, batch_accepted)?;
                }
            }
        }
        Ok(())
    }

    /// Finish a staged publication through its original bound transport.
    /// The operation lane coordinates with owner submit and other legacy
    /// publishers. SQLite source locks are released before the adapter call.
    pub fn publish(
        &self,
        store: &AskStore,
        bus: &AgentBusMessageRepository,
        session: &str,
        thread: &str,
        generation: u64,
        now: DateTime<Utc>,
        request: impl FnMut(&str, Value) -> anyhow::Result<Value>,
    ) -> anyhow::Result<Outcome> {
        self.publish_with(
            store,
            bus,
            session,
            thread,
            generation,
            now,
            false,
            || Ok(false),
            || Ok(None),
            request,
        )
    }

    pub fn publish_with(
        &self,
        store: &AskStore,
        bus: &AgentBusMessageRepository,
        session: &str,
        thread: &str,
        generation: u64,
        now: DateTime<Utc>,
        start_only: bool,
        active_turn_in_binding: impl Fn() -> anyhow::Result<bool>,
        select: impl FnOnce() -> anyhow::Result<Option<Publication>>,
        mut request: impl FnMut(&str, Value) -> anyhow::Result<Value>,
    ) -> anyhow::Result<Outcome> {
        let lane = user_input::session_input_lock(session)?;
        let held = if start_only && lane.held_by_current_thread() {
            lane.reserve()
        } else {
            lane.try_lock()
        };
        let _lane = match held {
            Ok(g) => g,
            Err(_) => return Ok(Outcome::Held),
        };
        let receipt_binding = (self.database.clone(), session.to_owned(), thread.to_owned(), generation);
        if !start_only {
            self.retire_old_reconciliation(store, bus, session, thread, generation, now)?;
        }
        let (plan, phase) = if let Some(staged) = self.staged(session)? {
            staged
        } else {
            let recovery = if start_only || !receipt_ready(&receipt_binding, now) {
                None
            } else {
                self.next_reconciliation(session, thread, generation, now)?
            };
            if let Some(plan) = recovery {
                if let Err(error) = self.reconcile_one(store, bus, &plan, &receipt_binding, now, &mut request) {
                    eprintln!(
                        "automatic input receipt recovery for {session}/{}: {error:#}",
                        plan.id
                    );
                }
            }
            let Some(plan) = select()? else {
                return Ok(Outcome::NoPublication);
            };
            self.stage(&plan)?;
            (plan, PLANNED)
        };
        ensure!(
            plan.session == session,
            "automatic publication recipient changed"
        );
        let batch = plan.batch()?;
        let original = &plan.members[0].envelope;
        if phase == ABORTING {
            self.release_unsent(store, bus, &plan, now)?;
            return Ok(Outcome::Unsent);
        }
        if start_only && phase == PLANNED && !plan.notes_at_start {
            if self.change_phase(&plan, PLANNED, ABORTING)? {
                self.release_unsent(store, bus, &plan, now)?;
                return Ok(Outcome::Unsent);
            }
            return Ok(Outcome::Held);
        }
        if original.thread_id != thread || original.runtime_generation != generation {
            if phase == PLANNED && self.change_phase(&plan, PLANNED, ABORTING)? {
                self.release_unsent(store, bus, &plan, now)?;
                return Ok(Outcome::Unsent);
            }
            if phase == SENDING {
                self.retire_replaced_publication(store, bus, &plan, SENDING, now)?;
            }
            return Ok(Outcome::Held);
        }
        let statuses = if phase == PLANNED {
            use crate::asks::pause_admission::{self, Gate};
            let gate = pause_admission::gate(store, session)?;
            if gate != Gate::Open {
                if gate != Gate::Paused || start_only
                    || pause_admission::delivery_gate(store, session, true)? != Gate::Open
                    || !active_turn_in_binding()?
                {
                    return Ok(Outcome::Held);
                }
                let mut only_tells = plan.trigger.is_none() && !plan.notes_at_start && !plan.rides_start;
                for member in &plan.members {
                    if !only_tells || !matches!(&member.origin, Origin::Bus { .. })
                        || !crate::agent_bus::delivery::is_passive_tell(&bus.canonical_message(&member.envelope.message.id)?)
                    {
                        only_tells = false;
                        break;
                    }
                }
                if !only_tells {
                    // A PLANNED record has never made an RPC. Release it so
                    // its blocked wake does not occupy the only publication slot.
                    if self.change_phase(&plan, PLANNED, ABORTING)? {
                        self.release_unsent(store, bus, &plan, now)?;
                    }
                    return Ok(Outcome::Held);
                }
            }
            let director_wakes = plan.members.iter()
                .filter(|member| crate::member_requests::is_director_wake_id(member.input_id()))
                .collect::<Vec<_>>();
            if director_wakes.iter().any(|member| member.envelope.message.delivery != Delivery::Soon)
                && (active_turn_in_binding()? || super::super::admission::waiting_owner(
                    &store.queue_repository()?.numbered_admission(session)?,
                ))
            {
                if self.change_phase(&plan, PLANNED, ABORTING)? {
                    self.release_unsent(store, bus, &plan, now)?;
                }
                return Ok(Outcome::Held);
            }
            let results = plan
                .members
                .iter()
                .filter_map(|m| match &m.origin {
                    Origin::Result(result) => Some(result.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let bus_members = plan
                .members
                .iter()
                .filter_map(|m| match &m.origin {
                    Origin::Bus { canonical_digest } => {
                        Some((canonical_digest.as_str(), &m.envelope))
                    }
                    _ => None,
                })
                .collect::<Vec<_>>();
            if self.disposed(&plan)?
                || reserve_results_with_budget(
                    store,
                    session,
                    &plan.id,
                    &results,
                    now,
                    plan.result_budget.as_ref(),
                    plan.rides_start,
                )?
                .is_none()
                || (!bus_members.is_empty()
                    && !bus.reserve_automatic(session, &plan.id, &bus_members)?)
                || self.disposed(&plan)?
                || super::super::incoming_review::hold_unsent_batch(
                    session, plan.members.iter().map(|member| match &member.origin {
                        Origin::Result(result) => result.source.delivery_id.as_str(),
                        Origin::Bus { .. } => member.envelope.message.id.as_str(),
                    }),
                )?
            {
                if self.change_phase(&plan, PLANNED, ABORTING)? {
                    self.release_unsent(store, bus, &plan, now)?;
                }
                return Ok(Outcome::Unsent);
            }
            // A staged automatic batch can survive a Director handoff. A
            // stale notice must not cross the native boundary with the batch.
            for member in director_wakes {
                let id = member.input_id();
                let message = bus.canonical_message(id)?;
                if let Err(error) = crate::app_server::bus_bridge::validate_project_request_wake(&message, session) {
                    if !crate::app_server::bus_bridge::quarantine_terminal_external_input(session, &message, &error)? {
                        return Err(error);
                    }
                    if self.change_phase(&plan, PLANNED, ABORTING)? {
                        self.release_unsent(store, bus, &plan, now)?;
                    }
                    return Ok(Outcome::Unsent);
                }
            }
            // Recovered PLANNED batches may already own their results.
            // Check revocable prompts again before the first native send.
            use crate::asks::continuation::stall;
            if results.iter().any(|r| stall::is_stall(&r.source))
                && !store.project_snapshot(|state| results.iter().all(|r| {
                    !stall::is_stall(&r.source) || (r.source.requester_cutex_session_id == session
                        && stall::authorized(state, &r.source))
                }))?
            {
                if self.change_phase(&plan, PLANNED, ABORTING)? {
                    self.release_unsent(store, bus, &plan, now)?;
                }
                return Ok(Outcome::Unsent);
            }
            if !self.change_phase(&plan, PLANNED, SENDING)? {
                return Ok(Outcome::Held);
            }
            // From this point any uncertain reply keeps the source claims and
            // their original status keys in reconciliation.
            match request(SUBMIT_METHOD, batch.submit_params()) {
                Ok(reply) => match batch.validate_submit(reply) {
                    Ok(statuses) => statuses,
                    Err(error) => {
                        self.detach(&plan)?;
                        return Err(error);
                    }
                },
                Err(error) if busy_refusal_reason(&error).is_some() => {
                    if self.change_phase(&plan, SENDING, ABORTING)? {
                        self.release_unsent(store, bus, &plan, now)?;
                    }
                    return Ok(Outcome::Unsent);
                }
                Err(error) => {
                    self.detach(&plan)?;
                    return Err(error);
                }
            }
        } else {
            if self.disposed_members(bus, &plan)?.len() == plan.members.len() {
                self.finish_publication(&plan, SENDING)?;
                return Ok(Outcome::Settled);
            }
            if !receipt_ready(&receipt_binding, now) {
                return Ok(Outcome::Held);
            }
            match probe_receipt(&receipt_binding, &batch, now, &mut request) {
                Ok(statuses) => statuses,
                Err(error) => {
                    self.detach(&plan)?;
                    return Err(error);
                }
            }
        };
        let waiting_for_boundary = plan.waits_for_independent_boundary(&statuses);
        let statuses_unconfirmed = statuses.iter().any(|status| {
            status.processing.state == ProcessingState::Held
                || !matches!(
                    status.delivery_state,
                    DeliveryState::Pending | DeliveryState::ContextPersisted
                )
        }) || self.disposed(&plan)?;
        let settled = match self.settle(store, bus, &plan, &statuses, now) {
            Ok(settled) => settled,
            Err(error) => {
                self.detach(&plan)?;
                return Err(error);
            }
        };
        if settled {
            self.finish_publication(&plan, SENDING)?;
            Ok(Outcome::Settled)
        } else if waiting_for_boundary {
            if self.detach(&plan)? {
                self.observe_waiting_notes(bus, &plan, &statuses)?;
            }
            Ok(if plan.notes_at_start { Outcome::WaitingForStart } else { Outcome::Pending })
        } else {
            if statuses_unconfirmed {
                self.detach(&plan)?;
            }
            Ok(Outcome::Pending)
        }
    }

    /// Negative preflight before opening AskStore. The same database
    /// contains staged publications and reconciliation for every binding.
    /// Positive results still go through the normal session lane and reread.
    pub fn for_binding_recovery(
        bus: &AgentBusMessageRepository,
        session: &str,
    ) -> anyhow::Result<Option<Self>> {
        let database = bus.database_path();
        if !database.try_exists()? {
            return Ok(None);
        }
        let pending = crate::store::observer::read(&database, hot_store::read_connection, |db| {
            if !hot_store::table_exists(db, "automatic_input_publications")? {
                return Ok(false);
            }
            Ok(db.query_row(
                "SELECT EXISTS(SELECT 1 FROM automatic_input_publications WHERE session=?1)",
                [session], |row| row.get::<_, bool>(0),
            )?)
        })?;
        Ok(pending.then_some(Self { database }))
    }

    /// The replacement observer may expose no batch RPCs. Release claims
    /// left by the preceding binding using local evidence only.
    pub fn retire_replaced_bindings(
        &self,
        store: &AskStore,
        bus: &AgentBusMessageRepository,
        session: &str,
        thread: &str,
        generation: u64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        if !self.database.try_exists()? {
            return Ok(());
        }
        let lane = user_input::session_input_lock(session)?;
        let Ok(_lane) = lane.try_lock() else {
            return Ok(());
        };
        self.retire_old_reconciliation(store, bus, session, thread, generation, now)?;
        let Some((plan, phase)) = self.staged(session)? else {
            return Ok(());
        };
        let original = &plan.members[0].envelope;
        if original.thread_id == thread && original.runtime_generation == generation {
            return Ok(());
        }
        if phase == SENDING {
            self.retire_replaced_publication(store, bus, &plan, SENDING, now)?;
        } else if phase == ABORTING || self.change_phase(&plan, PLANNED, ABORTING)? {
            self.release_unsent(store, bus, &plan, now)?;
        }
        Ok(())
    }

    fn disposed(&self, plan: &Publication) -> anyhow::Result<bool> {
        let ids = plan.members.iter().map(|member| match &member.origin {
            Origin::Result(result) => result.source.delivery_id.as_str(),
            Origin::Bus { .. } => member.envelope.message.id.as_str(),
        });
        super::super::input_disposal::any_requested_at(
            &self
                .database
                .with_file_name(super::super::input_ledger::DATABASE_FILE),
            &plan.session,
            ids,
        )
    }

    fn release_unsent(
        &self,
        store: &AskStore,
        bus: &AgentBusMessageRepository,
        plan: &Publication,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        bus.release_owner_carries(&plan.session, &plan.id)?;
        let asks: Vec<_> = plan
            .results()
            .map(|result| result.source.ask_id.as_str())
            .collect();
        if !asks.is_empty() {
            store.with_records(&asks, |state| {
                let ids: Vec<_> = plan
                    .results()
                    .filter_map(|result| plan.result_event(state, result))
                    .filter(|event| !event.acknowledged && event.turn_id.is_none())
                    .map(|event| event.event_id.clone())
                    .collect();
                if !ids.is_empty() {
                    if let Some(budget) = &plan.result_budget {
                        crate::asks::returns::refund_result_turn(state, &budget.domain, budget.at);
                    }
                }
                for id in ids {
                    delivery::release_event(state, &id, now);
                }
            })?;
        }
        self.finish_publication(plan, ABORTING)
    }
    fn settle(
        &self,
        store: &AskStore,
        bus: &AgentBusMessageRepository,
        plan: &Publication,
        statuses: &[Status],
        now: DateTime<Utc>,
    ) -> anyhow::Result<bool> {
        let mut complete = true;
        let mut result_proofs = Vec::new();
        let disposed = self.disposed_members(bus, plan)?;
        for (member, status) in plan.members.iter().zip(statuses) {
            if disposed.contains(member.source_id()) {
                continue;
            }
            let Some(receipt) = status.receipt.as_ref() else {
                complete = false;
                continue;
            };
            match &member.origin {
                Origin::Result(result) => result_proofs.push((result, receipt.turn_id.clone())),
                Origin::Bus { .. } => {
                    bus.observe_external_input(
                        &member.envelope.message.id,
                        &member.envelope,
                        &status,
                    )?;
                    if !bus.record_native_context_injected(
                        &plan.session,
                        &member.envelope.message.id,
                        &member.envelope,
                        receipt,
                        member.envelope.runtime_generation,
                    )? {
                        let snapshot = bus
                            .snapshot_by_message_id(&member.envelope.message.id)?
                            .context("automatic bus source disappeared")?;
                        ensure!(
                            snapshot.state == "delivered"
                                && snapshot.external_input.as_ref() == Some(&member.envelope),
                            "automatic bus source settlement changed"
                        );
                    }
                }
            }
        }
        if !result_proofs.is_empty() {
            let asks: Vec<_> = result_proofs
                .iter()
                .map(|(result, _)| result.source.ask_id.as_str())
                .collect();
            store.with_records(&asks, |state| -> anyhow::Result<()> {
                let mut proofs = Vec::new();
                for (result, turn) in result_proofs {
                    let event = plan
                        .result_event(state, result)
                        .context("automatic result reservation disappeared")?;
                    ensure!(
                        event.turn_id.as_ref().is_none_or(|prior| prior == &turn),
                        "automatic result receipt conflict"
                    );
                    proofs.push((event.event_id.clone(), turn));
                }
                for (id, turn) in proofs {
                    delivery::acknowledge_event(state, &id, &turn, now);
                }
                Ok(())
            })??;
        }
        Ok(complete)
    }

    fn disposed_members(
        &self,
        bus: &AgentBusMessageRepository,
        plan: &Publication,
    ) -> anyhow::Result<std::collections::BTreeSet<String>> {
        let mut disposed = super::super::input_disposal::requested_ids_at(
            &self
                .database
                .with_file_name(super::super::input_ledger::DATABASE_FILE),
            &plan.session,
            plan.members.iter().map(Member::source_id),
        )?;
        let bus_ids = plan
            .members
            .iter()
            .filter_map(|member| match member.origin {
                Origin::Bus { .. } => Some(member.source_id().to_owned()),
                _ => None,
            })
            .collect::<Vec<_>>();
        disposed.extend(bus.ordered_discarded_inputs(&plan.session, &bus_ids)?);
        Ok(disposed)
    }
}

impl Member {
    pub fn input_id(&self) -> &str {
        self.source_id()
    }

    fn source_id(&self) -> &str {
        match &self.origin {
            Origin::Result(result) => &result.source.delivery_id,
            Origin::Bus { .. } => &self.envelope.message.id,
        }
    }
}

#[cfg(test)]
#[path = "restart_receipt_tests.rs"]
mod restart_receipt_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_server::external_input::{Delivery, Message, Receipt, Source, SourceKind};
    use crate::asks::store::tests::{new_ask, REQUESTER, TARGET};
    use crate::management::v2::agent_bus_state::AgentBusQueuedMessage;
    use serde_json::json;

    fn envelope(id: &str, delivery: Delivery) -> Envelope {
        envelope_for(REQUESTER, id, delivery)
    }

    fn envelope_for(session: &str, id: &str, delivery: Delivery) -> Envelope {
        let mut envelope = Envelope {
            version: 1,
            owner_id: session.into(),
            thread_id: "thread".into(),
            runtime_generation: 7,
            message: Message { images:vec![],
                id: id.into(),
                source: Source {
                    kind: SourceKind::Agent,
                    id: TARGET.into(),
                },
                event_type: "message".into(),
                delivery,
                text: format!("text of {id}"),
            },
            view: None,
            semantic_sha256: String::new(),
        };
        envelope.semantic_sha256 = envelope.digest();
        envelope
    }

    fn response(plan: &Publication, proved: usize) -> Value {
        json!({"version":1, "ownerId":plan.session, "threadId":"thread", "runtimeGeneration":7,
            "statuses":plan.members.iter().enumerate().map(|(index, member)| {
                let envelope = &member.envelope;
                let receipt = (index < proved).then(|| {
                    let mut receipt = Receipt {
                        schema: "codex.external-input-receipt.v1".into(), receipt_id: String::new(),
                        owner_id: envelope.owner_id.clone(), thread_id: "thread".into(), message_id: envelope.message.id.clone(),
                        semantic_sha256: envelope.semantic_sha256.clone(), response_item_id: envelope.message.id.clone(),
                        turn_id: "real-turn".into(), ordinal: index as u64 + 1,
                    };
                    receipt.receipt_id = receipt.digest_id();
                    receipt
                });
                json!({"messageId":envelope.message.id, "semanticSha256":envelope.semantic_sha256,
                    "deliveryState":if receipt.is_some() { "context_persisted" } else { "unknown" },
                    "receipt":receipt, "processing":{"state":"none","attemptId":null,"reason":null}})
            }).collect::<Vec<_>>()
        })
    }

    fn queue_note(bus: &AgentBusMessageRepository, id: &str, now: DateTime<Utc>) -> String {
        queue_note_for(bus, REQUESTER, id, now)
    }

    fn queue_note_for(bus: &AgentBusMessageRepository, session: &str, id: &str, now: DateTime<Utc>) -> String {
        let digest = "a".repeat(64);
        bus.record_queued_isolated(AgentBusQueuedMessage {
            owner_cutex_session_id: session.into(), message_id: id.into(),
            from_cutex_session_id: Some(TARGET.into()), to_cutex_session_id: session.into(),
            from_runtime_agent_id: None, to_runtime_agent_id: None, delivery_mode: "passive".into(),
            content: format!("text of {id}"), queued_at: now, semantic_sha256: digest.clone(),
            canonical_envelope: serde_json::from_value(json!({
                "id":id,"from":TARGET,"to":session,"fromCutexSessionId":TARGET,"toCutexSessionId":session,
                "triggerTurn":false,"createdAtEpochSecs":1,"senderKind":"agent","deliveryMode":"passive",
                "content":format!("text of {id}")
            })).unwrap(),
        }).unwrap();
        digest
    }

    #[test]
    fn busy_batch_leaves_image_queued_and_idle_batch_delivers_it_after_turn() {
        use crate::app_server::external_input::{ExternalImage,ExternalImageOrigin};
        let root=std::env::temp_dir().join(format!("cutex-image-batch-{}",uuid::Uuid::new_v4()));
        let queue=AutomaticInputQueue::at_management_root(&root);
        let now=Utc::now();
        let candidates:Vec<_>=["image","text"].into_iter().map(|id|super::super::Candidate {
            id:id.into(),source:super::super::Source::Bus,may_wake:true,received_at:now,skip_wait:false,
        }).collect();
        let build=|c:&super::super::Candidate| {
            let mut e=envelope(&c.id,Delivery::AfterTurn);
            if c.id=="image" {
                e.version=3;
                e.message.images.push(ExternalImage{attachment_ref:"cutex:attachment/11111111-1111-4111-8111-111111111111".into(),
                    mime:"image/png".into(),size:12,sha256:"a".repeat(64),local_path:root.join("image.png"),
                    origin:ExternalImageOrigin{kind:"owner".into(),session_id:TARGET.into(),message_id:"m".into()}});
                e.semantic_sha256=e.digest();
            }
            Ok(Some(Member{envelope:e,origin:Origin::Bus{canonical_digest:"a".repeat(64)}}))
        };
        let busy=queue.plan(REQUESTER,&candidates,Some(std::time::Duration::ZERO),true,true,now,build).unwrap().unwrap();
        assert_eq!(busy.members.len(),1);
        assert_eq!(busy.members[0].envelope.message.id,"text");
        let idle=queue.plan(REQUESTER,&candidates,None,false,true,now,build).unwrap().unwrap();
        assert_eq!(idle.members[0].envelope.message.id,"image");
        assert_eq!(idle.members[0].envelope.message.delivery,Delivery::AfterTurn);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn director_request_waits_for_idle_unless_owner_explicitly_inserts() {
        let root = std::env::temp_dir().join(format!("cutex-director-request-batch-{}", uuid::Uuid::new_v4()));
        let queue = AutomaticInputQueue::at_management_root(&root);
        let now = Utc::now();
        let mut candidate = super::super::Candidate {
            id: format!("{}fixture", crate::member_requests::DIRECTOR_WAKE_PREFIX),
            source: super::super::Source::Bus,
            may_wake: true,
            received_at: now - chrono::Duration::minutes(10),
            skip_wait: false,
        };
        let plan = |candidate: &super::super::Candidate, busy| {
            queue.plan(REQUESTER, std::slice::from_ref(candidate), Some(std::time::Duration::ZERO),
                busy, true, now, |item| Ok(Some(Member {
                    envelope: envelope(&item.id, Delivery::AfterTurn),
                    origin: Origin::Bus { canonical_digest: "a".repeat(64) },
                }))).unwrap()
        };
        assert!(plan(&candidate, true).is_none());
        let idle = plan(&candidate, false).unwrap();
        assert_eq!(idle.trigger.as_deref(), Some(candidate.id.as_str()));
        assert_eq!(idle.members[0].envelope.message.delivery, Delivery::AfterTurn);
        candidate.skip_wait = true;
        let immediate = plan(&candidate, true).unwrap();
        assert_eq!(immediate.members[0].envelope.message.delivery, Delivery::Soon);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn owner_skip_wait_publishes_only_the_selected_wake_as_soon() {
        let root = std::env::temp_dir().join(format!("cutex-batch-skip-wait-{}", uuid::Uuid::new_v4()));
        let queue = AutomaticInputQueue::at_management_root(&root);
        let now = Utc::now();
        let mut candidates: Vec<_> = ["ordinary", "selected"].into_iter().map(|id| super::super::Candidate {
            id: id.into(), source: super::super::Source::Bus, may_wake: true, received_at: now, skip_wait: false,
        }).collect();
        let build = |candidate: &super::super::Candidate| Ok(Some(Member {
            envelope: envelope(&candidate.id, Delivery::AfterTurn),
            origin: Origin::Bus { canonical_digest: "a".repeat(64) },
        }));
        assert!(queue.plan(REQUESTER, &candidates, None, true, true, now, build).unwrap().is_none());
        let window = queue.current_window(REQUESTER).unwrap().unwrap();
        candidates[1].skip_wait = true;
        assert!(queue.plan(REQUESTER, &candidates, None, true, false, now, build).unwrap().is_none());
        let plan = queue.plan(REQUESTER, &candidates, None, true, true, now, build).unwrap().unwrap();
        assert_eq!(plan.members.len(), 1);
        assert_eq!(plan.members[0].envelope.message.id, "selected");
        assert_eq!(plan.members[0].envelope.message.delivery, Delivery::Soon);
        assert_eq!(plan.window_id, 0);
        assert_eq!(queue.current_window(REQUESTER).unwrap(), Some(window));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_later_note_cannot_move_the_deadline_or_overtake_two_results() {
        let root =
            std::env::temp_dir().join(format!("cutex-auto-deadline-{}", uuid::Uuid::new_v4()));
        let queue = AutomaticInputQueue::at_management_root(&root);
        let now = Utc::now();
        let candidates: Vec<_> = ["first", "second", "note"]
            .into_iter()
            .enumerate()
            .map(|(index, id)| super::super::Candidate {
                id: id.into(),
                source: if index < 2 {
                    super::super::Source::Result
                } else {
                    super::super::Source::Bus
                },
                may_wake: index < 2,
                skip_wait: false,
                received_at: now + chrono::Duration::seconds(index as i64),
            })
            .collect();
        let build = |candidate: &super::super::Candidate| {
            Ok(Some(Member {
                envelope: envelope(&candidate.id, Delivery::Passive),
                origin: Origin::Bus {
                    canonical_digest: "a".repeat(64),
                },
            }))
        };
        assert!(queue
            .plan(
                REQUESTER,
                &candidates[..1],
                Some(std::time::Duration::from_secs(5)),
                true,
                true,
                now,
                build
            )
            .unwrap()
            .is_none());
        assert!(queue
            .plan(
                REQUESTER,
                &candidates,
                Some(std::time::Duration::ZERO),
                true,
                true,
                now + chrono::Duration::seconds(4),
                build
            )
            .unwrap()
            .is_none());
        let due = queue
            .plan(
                REQUESTER,
                &candidates,
                None,
                true,
                true,
                now + chrono::Duration::seconds(5),
                build,
            )
            .unwrap()
            .unwrap();
        assert_eq!(due.trigger.as_deref(), Some("first"));
        assert_eq!(
            due.members
                .iter()
                .map(|member| member.envelope.message.id.as_str())
                .collect::<Vec<_>>(),
            ["first", "second", "note"]
        );
        assert_eq!(due.members[0].envelope.message.delivery, Delivery::Soon);
        assert_eq!(due.members[1].envelope.message.delivery, Delivery::Passive);
        let startup = queue
            .plan(
                REQUESTER,
                &candidates,
                None,
                false,
                true,
                now + chrono::Duration::seconds(3),
                build,
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            startup.members[0].envelope.message.delivery,
            Delivery::AfterTurn
        );
        let ride = queue
            .plan_for_boundary(
                REQUESTER,
                &candidates,
                None,
                false,
                true,
                now + chrono::Duration::seconds(3),
                Some(crate::app_server::pre_turn_notes::Budget {
                    notes: 2,
                    bytes: 1024 * 1024,
                }),
                crate::app_server::pre_turn_notes::Budget::default(),
                build,
            )
            .unwrap()
            .unwrap();
        assert!(ride.notes_at_start && ride.rides_start);
        assert!(ride.trigger.is_none());
        assert_eq!(
            ride.members
                .iter()
                .map(|member| member.envelope.message.id.as_str())
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
        assert!(ride
            .members
            .iter()
            .all(|member| member.envelope.message.delivery == Delivery::Passive));
        ride.batch().unwrap();
        let trigger_only = queue
            .plan_for_boundary(
                REQUESTER,
                &candidates,
                None,
                false,
                true,
                now + chrono::Duration::seconds(3),
                None,
                crate::app_server::pre_turn_notes::Budget { notes: 0, bytes: 0 },
                build,
            )
            .unwrap()
            .unwrap();
        assert_eq!(trigger_only.trigger.as_deref(), Some("first"));
        assert_eq!(trigger_only.members.len(), 1);
        let blocked_first = vec![
            candidates
                .iter()
                .find(|item| !item.may_wake)
                .unwrap()
                .clone(),
            candidates
                .iter()
                .find(|item| item.id == "first")
                .unwrap()
                .clone(),
            candidates
                .iter()
                .find(|item| item.id == "second")
                .unwrap()
                .clone(),
        ];
        for passive in [
            crate::app_server::pre_turn_notes::Budget {
                notes: 0,
                bytes: usize::MAX,
            },
            crate::app_server::pre_turn_notes::Budget {
                notes: 99,
                bytes: 0,
            },
        ] {
            let wake = queue
                .plan_for_boundary(
                    REQUESTER,
                    &blocked_first,
                    None,
                    false,
                    true,
                    now,
                    None,
                    passive,
                    build,
                )
                .unwrap()
                .unwrap();
            assert_eq!(wake.trigger.as_deref(), Some("first"));
            assert_eq!(wake.members.len(), 1);
            assert_eq!(
                wake.members[0].envelope.message.delivery,
                Delivery::AfterTurn
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn lost_submit_uses_only_status_and_each_source_waits_for_its_receipt() {
        if crate::test_support::test_runs_in_private_home(
            "management::v2::automatic_input::manifest::tests::lost_submit_uses_only_status_and_each_source_waits_for_its_receipt",
        ) {
            return;
        }
        exercise_mixed_publication(false);
    }

    #[test]
    fn ordered_replaced_binding_releases_claims_for_owner_disposition() {
        if crate::test_support::test_runs_in_private_home(
            "management::v2::automatic_input::manifest::tests::ordered_replaced_binding_releases_claims_for_owner_disposition",
        ) {
            return;
        }
        exercise_mixed_publication(true);
    }

    fn exercise_mixed_publication(replace_binding: bool) {
        let root =
            std::env::temp_dir().join(format!("cutex-auto-publication-{}", uuid::Uuid::new_v4()));
        let management = root.join("management-v2");
        let store = AskStore::at_runtime(&root);
        let bus = AgentBusMessageRepository::open(&management).unwrap();
        let queue = AutomaticInputQueue::at_management_root(&management);
        let _pass = crate::store::observer::begin();
        assert!(AutomaticInputQueue::for_binding_recovery(&bus, REQUESTER).unwrap().is_none());
        let now = Utc::now();
        let result_id = store
            .with_state(|state| {
                let (ask, _) = state
                    .create_ask(new_ask("auto-publish", "work"), now)
                    .unwrap();
                delivery::record_answer_delivery(state, &ask, "answer", now).unwrap()
            })
            .unwrap();
        let digest = queue_note(&bus, "note", now);
        let plan = Publication {
            id: "ordered-auto-fixture".into(),
            session: REQUESTER.into(),
            window_id: 1,
            members: vec![
                Member {
                    envelope: envelope("note", Delivery::Passive),
                    origin: Origin::Bus {
                        canonical_digest: digest,
                    },
                },
                Member {
                    envelope: envelope("result", Delivery::Soon),
                    origin: Origin::Result(PreparedResult {
                        delegation_source_v1: false, source: store.shared().unwrap().deliveries[&result_id].clone(),
                        native_message_id: "result".into(),
                        artifact_id: store
                            .put_artifact(b"text of result", "text/plain", &[], None, now)
                            .unwrap(),
                        view: json!({"id":"result"}),
                    }),
                },
            ],
            trigger: Some("result".into()),
            notes_at_start: false,
            rides_start: false,
            result_budget: None,
        };
        queue.stage(&plan).unwrap();
        if replace_binding {
            assert_eq!(
                queue
                    .publish(&store, &bus, REQUESTER, "thread", 7, now, |method, _| {
                        assert_eq!(method, SUBMIT_METHOD);
                        let mut reply = response(&plan, 0);
                        for status in reply["statuses"].as_array_mut().unwrap() {
                            status["deliveryState"] = json!("pending");
                        }
                        Ok(reply)
                    })
                    .unwrap(),
                Outcome::Pending
            );
            assert!(bus
                .read_now_notes(REQUESTER, Some(("thread", 7)))
                .unwrap()
                .1
                .contains(&"note".into()));
            assert_eq!(queue.staged(REQUESTER).unwrap().unwrap().1, SENDING);
            let (unrelated_delivery, unrelated_event) = store
                .with_state(|state| {
                    let (ask, _) = state
                        .create_ask(new_ask("unrelated-publish", "unrelated"), now)
                        .unwrap();
                    let id = delivery::record_answer_delivery(state, &ask, "unrelated-answer", now)
                        .unwrap();
                    let event = delivery::coalesce_selected_into_event(
                        state,
                        REQUESTER,
                        "unrelated-result",
                        vec![id.clone()],
                        now,
                    )
                    .unwrap();
                    // A reused batch label does not make this source a manifest member.
                    state.events.get_mut(&event).unwrap().automatic_batch_id =
                        Some(plan.id.clone());
                    (state.deliveries[&id].clone(), state.events[&event].clone())
                })
                .unwrap();
            assert!(AutomaticInputQueue::for_binding_recovery(&bus, "unrelated").unwrap().is_none());
            AutomaticInputQueue::for_binding_recovery(&bus, REQUESTER).unwrap().unwrap()
                .retire_replaced_bindings(&store, &bus, REQUESTER, "thread", 8, now)
                .unwrap();
            assert!(queue.staged(REQUESTER).unwrap().is_none());
            assert!(!bus.reserved_for_automatic_batch(REQUESTER, "note").unwrap());
            assert!(bus.owner_delivery_blocked(REQUESTER, "note").unwrap());
            let state = store.shared().unwrap();
            assert_eq!(
                plan.result_event(&state, plan.results().next().unwrap())
                    .unwrap()
                    .held_runtime_generation,
                Some(7)
            );
            assert_eq!(state.events[&unrelated_event.event_id], unrelated_event);
            assert_eq!(
                state.deliveries[&unrelated_delivery.delivery_id],
                unrelated_delivery
            );
            assert!(
                crate::asks::ledger::dismiss_input_id(&store, REQUESTER, &result_id, now).unwrap()
            );
            assert!(
                bus.owner_discard("note", None, "discarded by owner", false, now)
                    .unwrap()
                    .unwrap()
                    .changed
            );
            drop(bus);
            drop(store);
            drop(_pass);
            hot_store::evict_cached_readers_for_test(&management.join(hot_store::DATABASE_FILE));
            std::fs::remove_dir_all(root).unwrap();
            return;
        }
        assert!(queue
            .publish(
                &store,
                &bus,
                REQUESTER,
                "thread",
                7,
                now,
                |method, payload| {
                    assert_eq!(method, SUBMIT_METHOD);
                    assert_eq!(payload["messages"][0]["message"]["id"], "note");
                    assert!(bus.owner_delivery_blocked(REQUESTER, "note").unwrap());
                    assert!(bus.reserved_for_automatic_batch(REQUESTER, "note").unwrap());
                    assert!(!bus.owner_carried(REQUESTER, "note").unwrap());
                    assert_eq!(store.shared().unwrap().events.len(), 1);
                    anyhow::bail!("response lost")
                }
            )
            .is_err());
        let reopened = AutomaticInputQueue::at_management_root(&management);
        for proved in 0..=2 {
            let poll_at = now + chrono::Duration::seconds(2 * proved as i64);
            let outcome = reopened
                .publish(
                    &store,
                    &bus,
                    REQUESTER,
                    "thread",
                    7,
                    poll_at,
                    |method, _| {
                        assert_eq!(method, STATUS_METHOD);
                        Ok(response(&plan, proved))
                    },
                )
                .unwrap();
            assert_eq!(outcome, Outcome::NoPublication);
            assert_eq!(
                bus.message_state("note").unwrap().unwrap().0,
                if proved > 0 { "delivered" } else { "pending" }
            );
            assert_eq!(
                store
                    .shared()
                    .unwrap()
                    .events
                    .values()
                    .next()
                    .unwrap()
                    .acknowledged,
                proved == 2
            );
        }
        assert!(reopened.staged(REQUESTER).unwrap().is_none());
        assert!(reopened
            .next_reconciliation(REQUESTER, "thread", 7, now)
            .unwrap()
            .is_none());
        drop(bus);
        drop(store);
        drop(_pass);
        hot_store::evict_cached_readers_for_test(&management.join(hot_store::DATABASE_FILE));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn busy_results_use_receive_order_and_leave_next_up_on_their_own_receipts() {
        if crate::test_support::test_runs_in_private_home(
            "management::v2::automatic_input::manifest::tests::busy_results_use_receive_order_and_leave_next_up_on_their_own_receipts",
        ) {
            return;
        }
        use crate::asks::ledger::{apply_job, store_jobs};
        use crate::asks::store::ask_state_changes;
        use crate::management::v2::input_ledger::{InputLedger, Surface};

        let root = std::env::temp_dir().join(format!("cutex-auto-results-{}", uuid::Uuid::new_v4()));
        let management = root.join("management-v2");
        let store = AskStore::at_runtime(&root);
        let bus = AgentBusMessageRepository::open(&management).unwrap();
        let queue = AutomaticInputQueue::at_management_root(&management);
        let ledger = InputLedger::open(management.join("result-ledger.db"));
        let now = Utc::now();
        let initial = store.shared().unwrap();
        // Give both results the same timestamp to exercise the durable receive ordinal.
        let ids = ["first", "second"].map(|label| store.with_state(|state| {
            let (ask, _) = state.create_ask(new_ask(label, label), now).unwrap();
            delivery::record_answer_delivery(state, &ask, label, now).unwrap()
        }).unwrap());
        let (pending, candidates) = queue.coherent_pending(REQUESTER, &store, &bus, false, false)
            .unwrap().unwrap();
        assert_eq!(candidates.iter().map(|item| item.id.as_str()).collect::<Vec<_>>(),
            ids.iter().map(String::as_str).collect::<Vec<_>>());
        let apply = |before: &AskState, after: &AskState| {
            for job in store_jobs(before, after, &ask_state_changes(before, after).unwrap()) {
                apply_job(&ledger, &job);
            }
        };
        let surfaces = || ids.clone().map(|id|
            ledger.get(REQUESTER, &[id]).unwrap().records.into_iter().next().unwrap().surface);
        apply(&initial, &pending);
        assert_eq!(surfaces(), [Surface::NextUp; 2]);

        let plan = queue.plan(REQUESTER, &candidates, Some(std::time::Duration::ZERO), true, true, now, |candidate| {
            let id = candidate.id.clone();
            let artifact_id = store.put_artifact(id.as_bytes(), "text/plain", &[], None, now)?;
            Ok(Some(Member {
                envelope: envelope(&id, Delivery::Passive),
                origin: Origin::Result(PreparedResult {
                    delegation_source_v1: false, source: pending.deliveries[&id].clone(),
                    native_message_id: id.clone(),
                    artifact_id,
                    view: json!({"id": id}),
                }),
            }))
        }).unwrap().unwrap();
        let mut before = pending;
        queue.stage(&plan).unwrap();
        for proved in 0..=2 {
            queue.publish(&store, &bus, REQUESTER, "thread", 7, now, |method, params| {
                if proved == 0 {
                    assert_eq!(method, SUBMIT_METHOD);
                    assert_eq!(params["triggerId"], ids[0]);
                    assert_eq!(params["messages"][0]["message"]["id"], ids[0]);
                    assert_eq!(params["messages"][1]["message"]["id"], ids[1]);
                } else {
                    assert_eq!(method, STATUS_METHOD);
                }
                let mut reply = response(&plan, proved);
                for status in &mut reply["statuses"].as_array_mut().unwrap()[proved..] {
                    status["deliveryState"] = json!("pending");
                    status["processing"]["state"] = json!("pending");
                }
                Ok(reply)
            }).unwrap();
            let after = store.shared().unwrap();
            apply(&before, &after);
            assert_eq!(surfaces(), std::array::from_fn(|index| {
                if index < proved { Surface::Timeline } else { Surface::NextUp }
            }));
            before = after;
        }
        assert!(queue.staged(REQUESTER).unwrap().is_none());
        drop(ledger);
        drop(bus);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn slow_receipts_back_off_across_batches_without_blocking_the_next_binding() {
        if crate::test_support::test_runs_in_private_home(
            "management::v2::automatic_input::manifest::tests::slow_receipts_back_off_across_batches_without_blocking_the_next_binding",
        ) {
            return;
        }
        let root = std::env::temp_dir().join(format!("cutex-probe-backoff-{}", uuid::Uuid::new_v4()));
        let management = root.join("management-v2");
        let store = AskStore::at_runtime(&root);
        let bus = AgentBusMessageRepository::open(&management).unwrap();
        let queue = AutomaticInputQueue::at_management_root(&management);
        let now = Utc::now();
        let plans = ["first", "second"].map(|label| Publication {
            id: format!("ordered-auto-{label}"),
            session: REQUESTER.into(),
            window_id: i64::from(label == "second") + 1,
            members: vec![Member {
                envelope: envelope(label, Delivery::Passive),
                origin: Origin::Bus { canonical_digest: queue_note(&bus, label, now) },
            }],
            trigger: None,
            notes_at_start: false,
            rides_start: false,
            result_budget: None,
        });
        for plan in &plans {
            queue.stage(plan).unwrap();
            assert!(queue.publish(&store, &bus, REQUESTER, "thread", 7, now, |method, _| {
                assert_eq!(method, SUBMIT_METHOD);
                anyhow::bail!("submit response lost")
            }).is_err());
        }
        let mut timeouts = 0;
        let mut slow = |method: &str, _: Value| {
            assert_eq!(method, STATUS_METHOD);
            timeouts += 1;
            std::thread::sleep(std::time::Duration::from_millis(250));
            anyhow::bail!("status response timed out")
        };
        queue.publish(&store, &bus, REQUESTER, "thread", 7, now, &mut slow).unwrap();
        queue.publish(&store, &bus, REQUESTER, "thread", 7,
            now + chrono::Duration::milliseconds(500), &mut slow).unwrap();
        assert_eq!(timeouts, 1, "a second batch may not bypass the binding cooldown");
        let current = (queue.database.clone(), REQUESTER.to_owned(), "thread".to_owned(), 7);
        let replacement = (queue.database.clone(), REQUESTER.to_owned(), "thread".to_owned(), 8);
        assert!(receipt_ready(&replacement, now));
        assert!(!receipt_ready(&current, now + chrono::Duration::seconds(1)));
        assert!(receipt_ready(&current, now + chrono::Duration::seconds(3)));
        record_receipt_probe(&current, now + chrono::Duration::seconds(3), true);
        assert!(receipt_ready(&current, now + chrono::Duration::seconds(3)));
        drop(bus);
        drop(store);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn read_now_waits_for_validated_pending_note_status_after_lost_submit() {
        let root = std::env::temp_dir().join(format!("cutex-auto-recovery-{}", uuid::Uuid::new_v4()));
        // Admission opens the default roster separately from the queue, and
        // the process-wide input lane is keyed only by recipient.
        let _authority = crate::asks::store::tests::private_authority(&root);
        let recipient = format!("cutex.{}", uuid::Uuid::new_v4());
        let session = recipient.as_str();
        let management = root.join("management-v2");
        let store = AskStore::at_runtime(&root);
        let bus = AgentBusMessageRepository::open(&management).unwrap();
        let queue = AutomaticInputQueue::at_management_root(&management);
        let now = Utc::now();
        let plan = Publication {
            id: "ordered-auto-recovery".into(),
            session: session.into(),
            window_id: 1,
            members: ["note", "other-note"].into_iter().map(|id| Member {
                envelope: envelope_for(session, id, Delivery::Passive),
                origin: Origin::Bus { canonical_digest: queue_note_for(&bus, session, id, now) },
            }).collect(),
            trigger: None,
            notes_at_start: false, // Submitted in a busy gap, later read by a new turn.
            rides_start: false,
            result_budget: None,
        };
        let batch = plan.batch().unwrap();
        queue.stage(&plan).unwrap();
        let mut submits = 0;
        assert!(queue.publish(&store, &bus, session, "thread", 7, now, |method, params| {
            assert_eq!(method, SUBMIT_METHOD);
            assert_eq!(params, batch.submit_params());
            submits += 1;
            anyhow::bail!("submit reply lost")
        }).is_err());
        assert_eq!(submits, 1);
        let selection = || bus.read_now_notes(session, Some(("thread", 7))).unwrap();
        let diagnostic = || bus.input_ledger_backfill_items(None, 1).unwrap().0[0]
            .facts.delivery_diagnostics.as_ref().unwrap()["readNowDisabledReason"].clone();
        let (ready, blocked) = selection();
        assert!(ready.is_empty());
        assert_eq!(blocked.len(), 2);
        assert_eq!(diagnostic(), "orderedBatchPending");

        let mut probes = 0;
        for (i, (companion_pending, processing, reason, accepted)) in [
            (false, "pending", Value::Null, false),
            (true, "pending", Value::Null, true),
            (true, "held", json!("request_uncertain"), false),
        ].into_iter().enumerate() {
            queue.publish(&store, &bus, session, "thread", 7,
                now + chrono::Duration::seconds(2 * i as i64), |method, params| {
                    assert_eq!(method, STATUS_METHOD);
                    assert_eq!(params, batch.status_params());
                    probes += 1;
                    let mut reply = response(&plan, 0);
                    reply["statuses"][0]["deliveryState"] = json!("pending");
                    reply["statuses"][0]["processing"] = json!({
                        "state": processing,
                        "attemptId": (processing == "held").then(|| uuid::Uuid::new_v4().to_string()),
                        "reason": reason,
                    });
                    if companion_pending {
                        reply["statuses"][1]["deliveryState"] = json!("pending");
                        reply["statuses"][1]["processing"]["state"] = json!("pending");
                    }
                    Ok(reply)
                }).unwrap();
            assert_eq!(probes, i + 1);
            let (ready, blocked) = selection();
            let mut ids = ready.iter().chain(&blocked).map(String::as_str).collect::<Vec<_>>();
            ids.sort_unstable();
            assert_eq!(ids, ["note", "other-note"]);
            assert_eq!(ready.len(), 2 * usize::from(accepted));
            assert_eq!(blocked.len(), 2 * usize::from(!accepted));
            assert_eq!(diagnostic(), if accepted { Value::Null } else { json!("orderedBatchPending") });
        }
        queue.retire_replaced_bindings(&store, &bus, session, "thread", 8, now).unwrap();
        assert_eq!(diagnostic(), "orderedBindingReplaced");
        drop(bus);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn project_after_turn_allows_only_active_passive_tell_publication() {
        if crate::test_support::test_runs_in_private_home(
            "management::v2::automatic_input::manifest::tests::project_after_turn_allows_only_active_passive_tell_publication",
        ) {
            return;
        }
        use crate::asks::{
            project_control::{self, Membership, Mode, PauseRequest, Scope},
            routing_policy::{RoutingActor, RoutingContext},
        };
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let (store, root) = crate::asks::store::tests::temp_store("auto-pausing-tell");
        let management = root.join("management-v2");
        let bus = AgentBusMessageRepository::open(&management).unwrap();
        let queue = AutomaticInputQueue::at_management_root(&management);
        let now = Utc::now();
        store.with_state(|state| project_control::pause(
            state,
            &RoutingContext {
                project_id: "pausing-project".into(), authority_epoch: 0, current_director: None,
                actor: RoutingActor::Owner, operator_may_route: false,
            },
            &PauseRequest { action_id: "pause".into(), expected_epoch: 0,
                mode: Mode::AfterTurn, scope: Scope::Members, note: None },
            &Membership { revision: 1, members: [REQUESTER.to_owned()].into(), excluded: Default::default() },
            "private-host",
            now,
        )).unwrap().unwrap();

        let plan = |id: &str, delivery: Delivery| Publication {
            id: format!("ordered-auto-{id}"), session: REQUESTER.into(), window_id: 1,
            members: vec![Member {
                envelope: envelope(id, delivery.clone()),
                origin: Origin::Bus { canonical_digest: queue_note(&bus, id, now) },
            }],
            trigger: (delivery != Delivery::Passive).then(|| id.to_owned()),
            notes_at_start: false, rides_start: false, result_budget: None,
        };
        let publish = |plan: &Publication, active: bool, expect_submit: bool| {
            queue.publish_with(
                &store, &bus, REQUESTER, "thread", 7, now, false, || Ok(active),
                || Ok(Some(plan.clone())),
                |method, input| {
                    assert!(expect_submit, "paused wake or idle note made runtime IO");
                    assert_eq!(method, SUBMIT_METHOD);
                    assert!(input.get("triggerId").is_none_or(Value::is_null));
                    Ok(response(plan, 1))
                },
            ).unwrap()
        };
        let wake = plan("fake-wake", Delivery::AfterTurn);
        assert_eq!(publish(&wake, true, false), Outcome::Held);
        assert!(queue.staged(REQUESTER).unwrap().is_none());

        let tell = plan("directors-tell", Delivery::Passive);
        assert_eq!(publish(&tell, false, false), Outcome::Held);
        assert_eq!(publish(&tell, true, true), Outcome::Settled);
        assert!(queue.staged(REQUESTER).unwrap().is_none());
        assert!(store.inspect(|state| project_control::is_paused(state, REQUESTER)).unwrap());
    }

    #[test]
    fn accepted_idle_note_does_not_hold_the_next_publication() {
        if crate::test_support::test_runs_in_private_home(
            "management::v2::automatic_input::manifest::tests::accepted_idle_note_does_not_hold_the_next_publication",
        ) {
            return;
        }
        use crate::management::v2::{agent_bus_wake, input_ledger, server::ValidatedCutexRequest};
        let root = std::env::temp_dir().join(format!("cutex-auto-idle-{}", uuid::Uuid::new_v4()));
        let management = root.join("management-v2");
        let store = AskStore::at_runtime(&root);
        let bus = AgentBusMessageRepository::open(&management).unwrap();
        let queue = AutomaticInputQueue::at_management_root(&management);
        let now = Utc::now();
        let plan = |id, window_id| Publication {
            id: format!("ordered-auto-{id}"),
            session: REQUESTER.into(),
            window_id,
            members: vec![Member {
                envelope: envelope(id, Delivery::Passive),
                origin: Origin::Bus {
                    canonical_digest: queue_note(&bus, id, now),
                },
            }],
            trigger: None,
            notes_at_start: true,
            rides_start: false,
            result_budget: None,
        };
        let older = plan("old-note", 1);
        queue.stage(&older).unwrap();
        assert_eq!(
            queue
                .publish(
                    &store,
                    &bus,
                    REQUESTER,
                    "thread",
                    7,
                    now,
                    |method, payload| {
                        assert_eq!(method, SUBMIT_METHOD);
                        assert_eq!(payload["notesAtStart"], true);
                        let (available, blocked) = bus.read_now_notes(REQUESTER, Some(("thread", 7)))?;
                        assert!(available.is_empty());
                        assert_eq!(blocked, ["old-note"]);
                        let mut accepted = response(&older, 0);
                        accepted["statuses"][0]["deliveryState"] = json!("pending");
                        accepted["statuses"][0]["processing"]["state"] = json!("pending");
                        Ok(accepted)
                    }
                )
                .unwrap(),
            Outcome::WaitingForStart
        );
        assert_eq!(bus.message_state("old-note").unwrap().unwrap().0, "pending");
        assert!(bus.unsubmitted_note_ids(REQUESTER).unwrap().is_empty());
        let (_, facts, _) = bus.input_ledger_view("old-note").unwrap().unwrap();
        let diagnostics = facts.delivery_diagnostics.unwrap();
        assert_eq!(diagnostics["readNowRequiresBinding"], true);
        for (binding, reason) in [
            (Some(("thread", 7)), Value::Null),
            (Some(("thread", 8)), json!("orderedBindingReplaced")),
            (Some(("new-thread", 7)), json!("orderedBindingReplaced")),
            (None, json!("orderedBindingRechecking")),
        ] {
            let mut view = diagnostics.clone();
            crate::management::v2::agent_bus_state::project_read_now_binding(&mut view, binding);
            assert_eq!(view["readNowDisabledReason"], reason);
            crate::management::v2::agent_bus_state::project_read_now_binding(&mut view, Some(("thread", 7)));
            assert!(view.get("readNowDisabledReason").is_none());
            assert_eq!(view["readNowRequiresBinding"], true);
        }
        for (thread, generation) in [("new-thread", 7), ("thread", 8)] {
            let (available, blocked) = bus.read_now_notes(REQUESTER, Some((thread, generation))).unwrap();
            assert!(available.is_empty());
            assert_eq!(blocked, ["old-note"]);
            assert!(bus.reserve_note_carries(REQUESTER, "owner", thread, generation, &["old-note".into()],
                |_, _| panic!("a replacement runtime must not receive this note")).is_err());
        }

        // The actual wake owner-input path captures the accepted note's identity
        // without including its envelope on the new turn.
        let ledger = input_ledger::InputLedger::open(management.join("wake-ledger.db"));
        let wake = ValidatedCutexRequest {
            request_id: "idle-wake".into(),
            method: agent_bus_wake::METHOD.into(),
            params: json!({"inputIds": ["old-note"]}),
        };
        let (available, blocked) = bus.read_now_notes(REQUESTER, Some(("thread", 7))).unwrap();
        let mut wake_turns = 0;
        let result = agent_bus_wake::dispatch_with(true, &json!({}), &wake, || {
            agent_bus_wake::check_ordered_reservations(wake.params.get("inputIds"), &available, &blocked)?;
            Ok(available.len())
        }, |submit| {
            let ids = agent_bus_wake::capture_read_set(&ledger, REQUESTER, submit, wake.params.get("inputIds"), &available).unwrap();
            assert_eq!(ids, ["old-note"]);
            let owner = submit.params["clientUserMessageId"].as_str().unwrap();
            let carries = bus.reserve_note_carries(REQUESTER, owner, "thread", 7, &ids,
                |_, _| panic!("the runtime already accepted this note")).unwrap();
            assert!(carries.is_empty());
            assert!(bus.reserved_for_automatic_batch(REQUESTER, "old-note").unwrap());
            wake_turns += 1;
            Ok(json!({"disposition": "started", "turnId": "real-turn", "selectedNotes": ids.len()}))
        }).unwrap();
        assert_eq!(result["started"], true);
        assert_eq!(result["pendingNotes"], 1);
        assert_eq!(wake_turns, 1);

        let mut newer = plan("new-note", 2);
        newer.rides_start = true;
        let lane = user_input::session_input_lock(REQUESTER).unwrap();
        let owner_reservation = lane.lock().unwrap();
        assert_eq!(
            queue
                .publish_with(
                    &store,
                    &bus,
                    REQUESTER,
                    "thread",
                    7,
                    now,
                    true,
                    || Ok(false),
                    || Ok(Some(newer.clone())),
                    |method, _| {
                        assert_eq!(method, SUBMIT_METHOD);
                        Ok(response(&newer, 1))
                    }
                )
                .unwrap(),
            Outcome::Settled
        );
        drop(owner_reservation);
        assert_eq!(
            queue
                .publish(&store, &bus, REQUESTER, "thread", 7, now, |method, _| {
                    assert_eq!(method, STATUS_METHOD);
                    Ok(response(&older, 1))
                })
                .unwrap(),
            Outcome::NoPublication
        );
        assert_eq!(
            bus.message_state("old-note").unwrap().unwrap().0,
            "delivered"
        );
        assert_eq!(bus.snapshot_by_message_id("old-note").unwrap().unwrap()
            .external_input_last_observed.unwrap().receipt.unwrap().turn_id, "real-turn");
        assert!(!bus.reserved_for_automatic_batch(REQUESTER, "old-note").unwrap());
        assert!(queue
            .next_reconciliation(REQUESTER, "thread", 7, now)
            .unwrap()
            .is_none());

        let dismissed = plan("dismissed-note", 3);
        queue.stage(&dismissed).unwrap();
        assert_eq!(
            queue
                .publish(&store, &bus, REQUESTER, "thread", 7, now, |method, _| {
                    assert_eq!(method, SUBMIT_METHOD);
                    let mut accepted = response(&dismissed, 0);
                    accepted["statuses"][0]["deliveryState"] = json!("pending");
                    Ok(accepted)
                })
                .unwrap(),
            Outcome::WaitingForStart
        );
        assert!(bus
            .reserved_for_automatic_batch(REQUESTER, "dismissed-note")
            .unwrap());
        assert!(
            bus.owner_discard("dismissed-note", None, "discarded by owner", false, now)
                .unwrap()
                .unwrap()
                .changed
        );
        assert!(!bus
            .reserved_for_automatic_batch(REQUESTER, "dismissed-note")
            .unwrap());
        assert_eq!(
            queue
                .publish(&store, &bus, REQUESTER, "thread", 7, now, |_, _| {
                    panic!("fully disposed publication must settle without a runtime call")
                })
                .unwrap(),
            Outcome::NoPublication
        );
        assert!(queue
            .next_reconciliation(REQUESTER, "thread", 7, now)
            .unwrap()
            .is_none());
        drop(bus);
        drop(store);
        drop(ledger);
        std::fs::remove_dir_all(root).unwrap();
    }
}

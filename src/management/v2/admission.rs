//! Durable shared turn admission. Keys are variable-length base-65536 fractions:
//! inserting between neighbours never renumbers an ask.

use crate::asks::{
    model::{AskRecord, DeliveryKind, DeliveryState, ExecutionState, Hold},
    store::AskState,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdmissionRef {
    kind: AdmissionRefKind,
    pub id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum AdmissionRefKind {
    Owner,
    Ask,
}

impl AdmissionRef {
    pub fn owner(id: String) -> Self {
        Self { kind: AdmissionRefKind::Owner, id }
    }

    pub fn ask(id: String) -> Self {
        Self { kind: AdmissionRefKind::Ask, id }
    }

    fn matches(&self, item: &AdmissionItem) -> bool {
        let kind = match self.kind {
            AdmissionRefKind::Owner => "owner",
            AdmissionRefKind::Ask => "ask",
        };
        item.kind == kind && item.id == self.id
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdmissionItem {
    pub kind: String,
    pub id: String,
    pub position: u64,
    pub enqueued_at: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub included_notes: Vec<AdmissionNote>,
}

impl AdmissionItem {
    pub(crate) fn key_id(&self) -> String {
        format!("{}:{}", self.kind, self.id)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdmissionSnapshot {
    /// Negotiated capability and frozen busy deadline for the Pending Notes panel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordered_automatic_input: Option<OrderedAutomaticTiming>,
    #[serde(default)]
    pub auto_retry: Option<super::model_overload_retry::AutoRetry>,
    #[serde(default)]
    pub next_step: Vec<AdmissionNextStep>,
    #[serde(default)]
    pub current_turn: Option<AdmissionCurrentTurn>,
    pub revision: u64,
    #[serde(default)]
    pub order_revision: u64,
    pub items: Vec<AdmissionItem>,
    /// `ownerStop` while an owner stop holds every ride-along of the session
    /// (owner decision 2026-10-12); omitted otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ridealongs_held: Option<String>,
    /// True while the owner has waived the next owner-first opportunity
    /// (`cutex/userInput/queue/yield`, owner decision 2026-10-12); omitted
    /// otherwise. In memory only: a daemon restart drops it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub owner_yielded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderedAutomaticTiming {
    #[serde(default)]
    pub busy: bool,
    pub next_step_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdmissionNextStep {
    pub id: String,
    pub delivery_kind: String,
    pub label: Option<String>,
    pub enqueued_at: String,
    pub timing: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_step_at: Option<String>,
    /// Why an idle ridealong waits. A result deadline is computed by the
    /// scheduler; an accepted native input must await a durable receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_reason: Option<String>,
    /// Why this ride-along may not start a turn now: `ownerStop` (an owner
    /// stop holds every ride-along until resume or the owner's next message)
    /// or `ownerPause` (an explicit delegation pause holds ask results).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held: Option<String>,
    /// The delegation an `answer` / `question` / delegation-status `bus`
    /// ride-along belongs to (the delivery's ask id); omitted for other
    /// sources. Lets a client show and open that delegation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ask_id: Option<String>,
    /// Who it comes from, for display (`admission-ridealong-detail`): the
    /// sending agent's name (a tell), `name@host` (a cross-host tell), the
    /// delegate (a delegation result) or the system service (`Cutex Job
    /// Service`, …); omitted for an alarm and when unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// The sending host's label of a cross-host tell (`from` is then
    /// `name@host`); omitted otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_host: Option<String>,
    /// Authenticated peer instance for a remote sender.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_peer_instance_id: Option<String>,
    /// The sender's cutex session id when it is an agent on this host (a
    /// local delegate, a same-host tell), for its avatar; never another
    /// host's session; omitted otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_cutex_session_id: Option<String>,
    /// The first non-empty line of the message (an alarm: its text; an
    /// answer: its first line; a question: the first question), whitespace
    /// collapsed, at most [`RIDEALONG_PREVIEW_CHARS`] characters. Never more
    /// than that line.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settlement: Option<super::agent_bus_settlement_model::SettlementView>,
    /// A reported idle delivery stall (`delivery_stall`): the observer kept
    /// skipping this input while the agent was idle. Omitted otherwise.
    /// Added on Management reads from daemon memory; never persisted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_stall: Option<super::delivery_stall::DeliveryStallView>,
    #[serde(skip)]
    pub eligible: bool,
}

#[cfg(test)]
pub(crate) mod tests_support {
    pub(crate) fn next_step(id: &str) -> super::AdmissionNextStep {
        super::AdmissionNextStep {
            id: id.into(), delivery_kind: "bus".into(), label: None, enqueued_at: chrono::Utc::now().to_rfc3339(),
            timing: "afterTurn".into(), next_step_at: None, wait_reason: None, held: None, ask_id: None,
            from: None, from_host: None, from_peer_instance_id: None, from_cutex_session_id: None, preview: None,
            settlement: None, delivery_stall: None, eligible: true,
        }
    }
}

/// Longest `preview` of a next-step ride-along, in characters (with `…`).
pub const RIDEALONG_PREVIEW_CHARS: usize = 80;

/// Explain an existing retained-lease block; do not change scheduler eligibility,
/// fractional order, passive notes or an already accepted native receipt.
pub(crate) fn project_auto_retry(rows: &mut [AdmissionNextStep], retry: Option<&super::model_overload_retry::AutoRetry>) {
    if !retry.is_some_and(|retry| retry.holds_admission) { return; }
    for row in rows {
        if row.held.is_none() && row.wait_reason.as_deref() != Some("nativeReceipt") {
            row.wait_reason = Some("autoRetry".into());
        }
    }
}

/// The first non-empty line of `text`, whitespace collapsed, cut on a
/// character boundary to [`RIDEALONG_PREVIEW_CHARS`] (with `…`).
pub fn ridealong_preview(text: &str) -> Option<String> {
    let line = text.lines().find(|line| !line.trim().is_empty())?;
    super::summary::preview_text(line, RIDEALONG_PREVIEW_CHARS)
}

/// The first question text of a delegation question (`questions` is the
/// native `ToolRequestUserInputParams.questions` array).
fn question_preview(questions: &serde_json::Value) -> Option<String> {
    let first = questions.as_array()?.first()?;
    ["question", "header"].iter()
        .find_map(|key| first.get(*key).and_then(serde_json::Value::as_str).and_then(ridealong_preview))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionNote { pub label: String }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdmissionCurrentTurn {
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ask_id: Option<String>,
}

pub fn timing(created_at: &str, alarm: bool) -> (String, Option<String>) {
    let deadline = (!alarm).then(crate::agent_bus::delivery::wake_busy_wait).flatten()
        .and_then(|wait| crate::asks::parse_time(created_at)?.checked_add_signed(chrono::Duration::from_std(wait).ok()?));
    let timing = if deadline.is_some_and(|at| at <= chrono::Utc::now()) { "nextStep" } else { "afterTurn" };
    (timing.into(), deadline.map(|at| at.to_rfc3339()))
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredAdmission {
    #[serde(default)]
    pub snapshot: AdmissionSnapshot,
    #[serde(default)]
    keys: BTreeMap<String, OrderEntry>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    pub priority_asks: std::collections::BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderEntry {
    key: Vec<u16>,
    enqueued_at: String,
}

impl StoredAdmission {
    pub(super) fn park_owner(&mut self, id: &str) -> anyhow::Result<()> {
        if let Some(item) = self.snapshot.items.iter_mut().find(|item| item.kind == "owner" && item.id == id && item.state != "held") {
            item.state = "held".into();
            self.snapshot.revision = super::user_input::next_revision(self.snapshot.revision)?;
        }
        Ok(())
    }

    pub(crate) fn persisted_eq(&self, other: &Self) -> bool {
        let mut left = self.clone();
        let mut right = other.clone();
        for step in &mut left.snapshot.next_step { step.eligible = false; }
        for step in &mut right.snapshot.next_step { step.eligible = false; }
        left == right
    }
}

fn between(left: &[u16], right: Option<&[u16]>) -> Vec<u16> {
    let mut key = Vec::new();
    let mut upper = right;
    for index in 0.. {
        let low = left.get(index).copied().unwrap_or(0);
        let high = upper
            .and_then(|v| v.get(index))
            .copied()
            .unwrap_or(u16::MAX);
        if high > low + 1 {
            key.push(low + (high - low) / 2);
            return key;
        }
        key.push(low);
        if low < high {
            upper = None;
        }
    }
    unreachable!()
}

fn after(tail: &[u16]) -> Vec<u16> {
    let mut key = tail.to_vec();
    if let Some(last) = key.last_mut().filter(|digit| **digit < u16::MAX - 1) {
        *last += 1;
    } else {
        key.push(1);
    }
    key
}

impl StoredAdmission {
    pub fn sync(&mut self, items: Vec<AdmissionItem>) -> anyhow::Result<AdmissionSnapshot> {
        self.sync_approved(items, &std::collections::BTreeSet::new())
    }

    pub fn sync_approved(&mut self, mut items: Vec<AdmissionItem>, approved: &std::collections::BTreeSet<String>) -> anyhow::Result<AdmissionSnapshot> {
        // Legacy rows are materialized together in their old enqueue-time order.
        // Once recorded, even a hold/review transition cannot change their key.
        items.sort_by(|a, b| {
            (!self.priority_asks.contains(&a.id)).cmp(&(!self.priority_asks.contains(&b.id)))
                .then_with(|| crate::asks::parse_time(&a.enqueued_at)
                .cmp(&crate::asks::parse_time(&b.enqueued_at)))
                .then_with(|| (a.kind != "owner").cmp(&(b.kind != "owner")))
        });
        // Only live numbered rows retain keys. New review approvals use their
        // original creation time; explicit owner moves keep their assigned key.
        self.keys.retain(|id, _| items.iter().any(|item| item.key_id() == *id));
        for (index, item) in items.iter().enumerate() {
            if self
                .keys
                .get(&item.key_id())
                .is_none_or(|entry| entry.enqueued_at != item.enqueued_at)
            {
                let right = if item.kind == "ask" && self.priority_asks.contains(&item.id) {
                    items.iter().filter(|later| !self.priority_asks.contains(&later.id))
                        .filter_map(|later| self.keys.get(&later.key_id())).map(|entry| &entry.key).min().cloned()
                } else if item.kind == "ask" && approved.contains(&item.id) {
                    items[index + 1..].iter().filter_map(|later| self.keys.get(&later.key_id()))
                        .map(|entry| &entry.key).min().cloned()
                } else { None };
                let left = self.keys.values().map(|entry| &entry.key)
                    .filter(|key| right.as_ref().is_none_or(|right| *key < right))
                    .max().cloned().unwrap_or_default();
                self.keys.insert(
                    item.key_id(),
                    OrderEntry {
                        key: right.as_ref().map_or_else(|| after(&left), |right| between(&left, Some(right))),
                        enqueued_at: item.enqueued_at.clone(),
                    },
                );
            }
        }
        items.sort_by(|a, b| (!self.priority_asks.contains(&a.id)).cmp(&(!self.priority_asks.contains(&b.id)))
            .then_with(|| self.keys[&a.key_id()].key.cmp(&self.keys[&b.key_id()].key)));
        for (index, item) in items.iter_mut().enumerate() {
            item.position = index as u64 + 1;
        }
        if !items.iter().map(|item| (&item.kind, &item.id))
            .eq(self.snapshot.items.iter().map(|item| (&item.kind, &item.id))) {
            self.snapshot.order_revision = super::user_input::next_revision(self.snapshot.order_revision)?;
        }
        if items != self.snapshot.items {
            self.snapshot.revision = super::user_input::next_revision(self.snapshot.revision)?;
            self.snapshot.items = items;
        }
        Ok(self.snapshot.clone())
    }

    pub fn remove_owner(&mut self, id: &str) -> anyhow::Result<()> {
        self.keys.remove(&format!("owner:{id}"));
        let before = self.snapshot.items.len();
        self.snapshot.items.retain(|item| item.kind != "owner" || item.id != id);
        if before != self.snapshot.items.len() {
            self.snapshot.order_revision = super::user_input::next_revision(self.snapshot.order_revision)?;
            for (index, item) in self.snapshot.items.iter_mut().enumerate() { item.position = index as u64 + 1; }
            self.snapshot.revision = super::user_input::next_revision(self.snapshot.revision)?;
        }
        Ok(())
    }

    pub fn move_owner(
        &mut self,
        id: &str,
        before: Option<&AdmissionRef>,
        may_pass: bool,
    ) -> anyhow::Result<bool> {
        use super::user_input::QueueMoveError;
        let original: Vec<_> = self.snapshot.items.iter().map(|item| (item.kind.clone(), item.id.clone())).collect();
        let items = &mut self.snapshot.items;
        let from = items
            .iter()
            .position(|item| item.kind == "owner" && item.id == id)
            .ok_or_else(|| QueueMoveError::NotFound(id.into()))?;
        let before = match before {
            Some(reference) => items
                .iter()
                .position(|item| reference.matches(item))
                .ok_or_else(|| QueueMoveError::AdmissionNotFound(reference.id.clone()))?,
            None => items.len(),
        };
        let to = if before > from { before - 1 } else { before };
        if to == from {
            return Ok(false);
        }
        if !may_pass && to < from && items[to..from].iter().any(|item| item.kind != "owner") {
            return Err(QueueMoveError::PassingNotAllowed.into());
        }
        let item = items.remove(from);
        let left = to
            .checked_sub(1)
            .map(|index| self.keys[&items[index].key_id()].key.as_slice())
            .unwrap_or_default();
        let right = items
            .get(to)
            .map(|item| self.keys[&item.key_id()].key.as_slice());
        let mut key = between(left, right);
        while self
            .keys
            .iter()
            .any(|(id, entry)| *id != item.key_id() && entry.key == key)
        {
            key = between(left, Some(&key));
        }
        self.keys
            .get_mut(&item.key_id())
            .expect("registered owner")
            .key = key;
        items.insert(to, item);
        items.sort_by_key(|item| !self.priority_asks.contains(&item.id));
        for (index, item) in items.iter_mut().enumerate() {
            item.position = index as u64 + 1;
        }
        if !items.iter().map(|item| (&item.kind, &item.id)).eq(original.iter().map(|(kind, id)| (kind, id))) {
            self.snapshot.order_revision = super::user_input::next_revision(self.snapshot.order_revision)?;
        }
        self.snapshot.revision = super::user_input::next_revision(self.snapshot.revision)?;
        Ok(true)
    }
}

pub(crate) fn is_numbered_ask(ask: &AskRecord) -> bool {
    ask.remote.is_none() && (ask.execution == ExecutionState::Queued || ask.resume_pending())
}

pub(crate) fn ask_items(state: &AskState, session: &str) -> Vec<AdmissionItem> {
    let paused = state.pauses.contains_key(session)
        || crate::asks::agent_pause::is_paused(state, session);
    let mut items = Vec::new();
    let mut ordered: Vec<_> = state.asks.values().filter(|ask| {
        ask.target_cutex_session_id == session && is_numbered_ask(ask)
    }).collect();
    ordered.sort_by_key(|ask| ask.seq);
    for ask in ordered {
        let hold = ask
            .hold
            .as_ref()
            .and_then(|hold| serde_json::to_value(hold).ok())
            .and_then(|value| {
                value
                    .get("reason")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
            });
        items.push(AdmissionItem {
            kind: "ask".into(),
            id: ask.ask_id.clone(),
            position: 0,
            enqueued_at: ask.created_at.clone(),
            state: if paused || matches!(ask.hold, Some(Hold::Paused { .. })) {
                "paused"
            } else if hold.is_some() || ask.execution == ExecutionState::PendingReview {
                "held"
            } else {
                "waiting"
            }
            .into(),
            hold,
            delivery_kind: None,
            label: None,
            included_notes: Vec::new(),
        });
    }
    items
}

/// The `held` reason of a ride-along of `session`: an owner stop holds all
/// of them; an explicit delegation pause holds ask results only.
pub(crate) fn ridealong_held(state: &AskState, session: &str, ask_result: bool) -> Option<String> {
    if crate::asks::agent_pause::is_paused(state, session) {
        return Some("agentPause".into());
    }
    let pause = state.pauses.get(session)?;
    if pause.stop_hold {
        Some(crate::asks::control::HELD_OWNER_STOP.into())
    } else {
        ask_result.then(|| crate::asks::control::ORIGIN_OWNER_PAUSE.into())
    }
}

pub(crate) fn ask_next_step(state: &AskState, session: &str) -> Vec<AdmissionNextStep> {
    let held = ridealong_held(state, session, true);
    // What asks::returns does: a busy requester's pending results go
    // together once the oldest of them waited the busy wait, also while its
    // running turn holds an admission lease (a delegation-event or ask turn:
    // the next-step event goes beside that lease). Results already sent at
    // the next step show `nextStep` since they were sent.
    let oldest = crate::asks::returns::oldest_pending(state, session).map(|at| at.to_rfc3339());
    // A pending review refusal takes them all at the next step at once (023 Q3).
    let refused = crate::asks::returns::pending_review_refusal(state, session);
    state.deliveries.values().filter(|delivery| {
        delivery.requester_cutex_session_id == session && !delivery.passive
            && (crate::asks::delivery::actionable(state, delivery)
                || delivery.state == DeliveryState::QueuedAsEvent)
            // A stored copy of an attempt's answer (an event queued before
            // the finalize guard may carry both): one row per answer.
            && !crate::asks::delivery::duplicate_answer(state, delivery)
    }).map(|delivery| {
        let sent_next_step = (delivery.state == DeliveryState::QueuedAsEvent)
            .then(|| delivery.event_id.as_ref().and_then(|id| state.events.get(id)))
            .flatten()
            .filter(|event| crate::asks::returns::is_next_step_event(&event.native_message_id));
        let (timing, next_step_at) = match sent_next_step {
            Some(event) => ("nextStep".to_string(), Some(event.created_at.clone())),
            None if delivery.state == DeliveryState::Pending && refused => ("nextStep".to_string(), Some(delivery.created_at.clone())),
            None if delivery.state == DeliveryState::Pending => timing(oldest.as_deref().unwrap_or(&delivery.created_at), false),
            None => timing(&delivery.created_at, false),
        };
        let (kind, generic) = match delivery.kind {
            DeliveryKind::Answer => ("answer", "Answer"),
            DeliveryKind::Question => ("question", "Question"),
            DeliveryKind::State => ("bus", "Delegation status"),
        };
        // The delegation's title says which one it is (the kind is already in `deliveryKind`).
        let ask = state.asks.get(&delivery.ask_id);
        let label = ask.map(|ask| ask.title.trim()).filter(|title| !title.is_empty()).unwrap_or(generic);
        // The delegate sends answers, questions and status changes.
        let from = ask.and_then(|ask| match &ask.remote {
            Some(remote) => Some(format!("{}@{}", crate::peers::wire::sanitize_name(&remote.target_name),
                crate::peers::wire::sanitize_name(&remote.label))),
            None => ask.target_name.as_deref().map(str::trim).filter(|name| !name.is_empty()).map(str::to_string),
        });
        // A local delegation's delegate (a remote one is another host's).
        let from_cutex_session_id = ask.filter(|ask| ask.remote.is_none())
            .map(|ask| ask.target_cutex_session_id.trim()).filter(|id| !id.is_empty()).map(str::to_string);
        let peer = ask.and_then(|ask| ask.remote.as_ref());
        let preview = match delivery.kind {
            DeliveryKind::Answer => state.answers.get(&delivery.ref_id)
                .and_then(|answer| answer.preview.as_deref()).and_then(ridealong_preview),
            DeliveryKind::Question => state.questions.get(&delivery.ref_id)
                .and_then(|question| question_preview(&question.questions)),
            DeliveryKind::State => None,
        };
        AdmissionNextStep {
            id: delivery.delivery_id.clone(), delivery_kind: kind.into(), label: Some(label.into()),
            enqueued_at: delivery.created_at.clone(), timing, next_step_at,
            held: if crate::asks::returns::native_held(delivery).is_some() { Some(crate::asks::control::HELD_OWNER_STOP.into()) }
                else if crate::asks::returns::delivery_admissible(state,session,delivery) { None } else { held.clone() },
            wait_reason: (delivery.state == DeliveryState::QueuedAsEvent).then(|| "nativeReceipt".into()),
            ask_id: Some(delivery.ask_id.clone()), from, from_cutex_session_id, preview,
            from_host: peer.map(|peer| crate::peers::wire::sanitize_name(&peer.label)),
            from_peer_instance_id: peer.filter(|peer| crate::peers::valid_id(&peer.peer_id)).map(|peer| peer.peer_id.clone()),
            settlement: None, delivery_stall: None,
            eligible: crate::asks::returns::delivery_admissible(state, session, delivery)
                && crate::asks::delivery::actionable(state, delivery),
        }
    }).collect()
}

/// The bridge holds session_input_lock until the native submit is reserved.
/// Unknown/accepted native receipts remain visible and must be reconciled first.
/// An owner stop holds every ride-along: neither the idle head start nor the
/// 30 s owner liveness bound (`admission_wait`) releases it.
pub fn delivery_may_start(session: &str, id: &str) -> anyhow::Result<bool> {
    Ok(delivery_start(session, id)?.is_ok())
}

/// Optimistic plan checks before a ride-along start (bus, queue and ask
/// revisions are host-wide). A busy host may change one between the read
/// and the check; only that stale plan is retried, a few times, before
/// reporting `admissionStale`. A busy lifecycle fence or Ask store
/// (`fenceBusy`) and an unavailable plan (`admissionUnavailable`) are not
/// retried here: the caller's next pass checks again.
const DELIVERY_START_ATTEMPTS: usize = 3;

/// [`delivery_may_start`] with the stage that refused the start (an idle
/// delivery stall diagnostic, `delivery_stall::STAGES`).
pub fn delivery_start(session: &str, id: &str) -> anyhow::Result<Result<(), &'static str>> {
    let queue = super::user_input::user_input_repository()?;
    let store = queue.ask_store();
    for _ in 0..DELIVERY_START_ATTEMPTS {
        if super::owner_held::blocks_delivery(session)? {
            return Ok(Err("ownerHeld"));
        }
        let snapshot = store.shared()?;
        let Some(plan) = queue.prepare_scheduler_admission(session, &snapshot, true)? else {
            return Ok(Err("admissionUnavailable"));
        };
        // A timed-out owner lane can publish a held input while the Bus
        // projection waits. Its durable queue is separate from this plan.
        if super::owner_held::blocks_delivery(session)? {
            return Ok(Err("ownerHeld"));
        }
        let owner_first = owner_first(session);
        // None: the fence or Ask store was busy; Some(None): the plan is stale.
        let decided = crate::asks::pause_admission::with_state_or(&store, None, |state, _| {
            Some(queue.scheduler_admission_is_current(session, state, true, &plan)
                .then(|| delivery_start_first(session, id, state, owner_first, &plan.snapshot)))
        })?;
        match decided {
            None => return Ok(Err("fenceBusy")),
            Some(Some(decided)) => return Ok(decided),
            Some(None) => continue,
        }
    }
    Ok(Err("admissionStale"))
}

pub(crate) fn project_result_window(
    rows: &mut [AdmissionNextStep], state: &AskState, session: &str,
    context: crate::asks::result_coalescing::Context,
    settings: crate::config::result_coalescing::ResultCoalescing,
    now: chrono::DateTime<chrono::Utc>, numbered_waiting: bool,
) {
    if numbered_waiting || state.presence.get(session).is_some_and(|p| p.busy) {
        return;
    }
    let due = crate::asks::result_coalescing::release_at(state, session, context, settings, now);
    for row in rows.iter_mut().filter(|row| row.delivery_kind == "answer"
        && row.eligible && row.held.is_none() && row.wait_reason.is_none()) {
        // Busy insertion timing is not an idle result batching deadline.
        row.next_step_at = due.map(|at| at.to_rfc3339());
        row.wait_reason = due.map(|_| "resultCoalescing".into());
    }
}

#[cfg(test)]
pub(crate) fn delivery_may_start_with(queue: &super::user_input::UserInputRepository, session: &str, id: &str, state: &AskState) -> anyhow::Result<bool> {
    if super::owner_held::blocks_delivery(session)? {
        return Ok(false);
    }
    let admission = queue.admission_with_state(session, state)?;
    Ok(delivery_may_start_first(session, id, state, owner_first(session), &admission))
}

/// `owner_first` (decision 1, [`owner_first`]): a ride-along waits while the
/// first waiting admission item is the owner's. Only then: an ask queued
/// ahead of the owner keeps today's order (the ask may wait for ride-alongs,
/// so blocking them too would deadlock all three).
fn delivery_may_start_first(
    session: &str, id: &str, state: &AskState, owner_first: bool, admission: &AdmissionSnapshot,
) -> bool {
    delivery_start_first(session, id, state, owner_first, admission).is_ok()
}

fn delivery_start_first(
    session: &str, id: &str, state: &AskState, owner_first: bool, admission: &AdmissionSnapshot,
) -> Result<(), &'static str> {
    if crate::asks::agent_pause::is_paused(state, session) { return Err("paused"); }
    if state.leases.contains_key(session) { return Err("lease"); }
    if crate::asks::control::stop_held(state, session) { return Err("stopHold"); }
    if crate::member_requests::is_director_wake_id(id) && waiting_owner(admission) {
        return Err("ownerFirst");
    }
    if owner_first && !owner_priority(session)
        && admission.items.iter().find(|item| item.state == "waiting").is_some_and(|item| item.kind == "owner")
    {
        return Err("ownerFirst");
    }
    if owner_priority(session) {
        if admission.items.iter().any(|item| item.kind == "owner" && item.state == "waiting") {
            return Err("ownerPriority");
        }
        owner_started(session);
    }
    if admission.next_step.iter().any(|item| item.id == id && item.eligible) { Ok(()) } else { Err("notEligible") }
}

pub fn waiting_owner(admission: &AdmissionSnapshot) -> bool {
    admission.items.iter().any(|item| item.kind == "owner" && item.state == "waiting")
}

/// Owner precedence used by an idle automatic batch's triggering member.
pub fn owner_defers_delivery(session: &str, admission: &AdmissionSnapshot) -> anyhow::Result<bool> {
    if super::owner_held::blocks_delivery(session)? {
        return Ok(true);
    }
    let waiting = || admission.items.iter().filter(|item| item.state == "waiting");
    if owner_priority(session) {
        if waiting().any(|item| item.kind == "owner") {
            return Ok(true);
        }
        owner_started(session);
    } else if owner_first(session) {
        return Ok(waiting().next().is_some_and(|item| item.kind == "owner"));
    }
    Ok(false)
}

// Notifications are coalesced per session and consumed outside source-store
// locks. The runtime driver performs both projection publication and idle flush.
#[derive(Default)]
struct AdmissionChanges {
    due: BTreeMap<String, std::time::Instant>,
    retry_pending: BTreeSet<String>,
    deferrals: BTreeMap<String, (u32, std::time::Instant)>,
}
impl AdmissionChanges {
    fn retry(&mut self, session: &str, now: std::time::Instant) -> u32 {
        self.deferrals.retain(|_, (_, at)| now.saturating_duration_since(*at) < ADMISSION_RETRY_STREAK_RESET);
        let entry = self.deferrals.entry(session.into()).or_insert((0, now));
        entry.0 = entry.0.saturating_add(1);
        entry.1 = now;
        let streak = entry.0;
        // Two quick retries ride out a short hold; then 2 s, 4 s, 8 s.
        let delay = ADMISSION_RETRY_DELAY * (1u32 << streak.saturating_sub(2).min(ADMISSION_RETRY_MAX_SHIFT));
        let at = now + delay;
        // Repeated deferrals cannot postpone an existing wake or multiply it.
        self.due.entry(session.into()).and_modify(|due| *due = (*due).min(at)).or_insert(at);
        self.retry_pending.insert(session.into());
        streak
    }
    fn settle(&mut self, session: &str) {
        // A flush can schedule a retry and return Ok, or another worker can
        // defer concurrently. Preserve the streak along with that pending wake.
        if !self.retry_pending.contains(session) {
            self.deferrals.remove(session);
        }
    }
    fn take_ready(&mut self, now: std::time::Instant) -> Vec<String> {
        let ready: Vec<_> = self.due.iter().filter(|(_, at)| **at <= now).map(|(session, _)| session.clone()).collect();
        for session in &ready { self.consume(session); }
        ready
    }
    fn consume(&mut self, session: &str) {
        self.due.remove(session);
        self.retry_pending.remove(session);
    }
}
const ADMISSION_RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(1);
fn changes() -> &'static (std::sync::Mutex<AdmissionChanges>, std::sync::Condvar) {
    static CHANGES: std::sync::OnceLock<(std::sync::Mutex<AdmissionChanges>, std::sync::Condvar)> = std::sync::OnceLock::new();
    CHANGES.get_or_init(Default::default)
}
pub fn changed(session: &str) {
    // Independent of the admission worker's consumable change queue.
    crate::asks::scheduler::busy_queue::invalidate(session);
    let (pending, wake) = changes();
    pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner).due.insert(session.into(), std::time::Instant::now());
    wake.notify_one();
}
/// Consecutive deferrals per session (r273 stab). A session whose admission
/// keeps finding the lifecycle fence busy backs off 1 s, 2 s, 4 s, 8 s
/// instead of re-running its whole admission pass (and owner-queue flush,
/// which reads native history) every second for as long as the fence stays
/// contended (after two quick 1 s retries). A successful pass, or a quiet
/// minute, resets the streak.
const ADMISSION_RETRY_MAX_SHIFT: u32 = 3;
const ADMISSION_RETRY_STREAK_RESET: std::time::Duration = std::time::Duration::from_secs(60);
/// Reset the streak after a completed admission pass with no outstanding retry.
pub fn admission_settled(session: &str) {
    changes().0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).settle(session);
}
/// A busy lifecycle fence is a temporary hold, not a consumed admission change.
/// Returns how many consecutive deferrals this session has had (1 = first).
pub fn retry_later(session: &str) -> u32 {
    let now = std::time::Instant::now();
    let (pending, wake) = changes();
    let streak = pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner).retry(session, now);
    wake.notify_one();
    streak
}
/// `Some(streak)` when the error was a deferral (and a retry is scheduled).
pub fn retry_deferred(session: &str, error: &anyhow::Error) -> Option<u32> {
    // The worker consumes the wake before reading the queue projection.
    // Verifying the Ask store later need not generate another queue change.
    // Keep the retry local to this session and reuse the bounded backoff.
    (error.is::<crate::asks::pause_admission::Deferred>()
        || error.is::<crate::asks::store::UnverifiedAskOverview>())
    .then(|| retry_later(session))
}
pub fn take_change(session: &str) -> bool {
    let mut pending = changes().0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if pending.due.get(session).is_some_and(|at| *at <= std::time::Instant::now()) {
        pending.consume(session); true
    } else { false }
}
pub fn take_changes() -> Vec<String> {
    changes().0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take_ready(std::time::Instant::now())
}
pub fn wait_for_changes(timeout: std::time::Duration) {
    let (pending, wake) = changes();
    let guard = pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let now = std::time::Instant::now();
    let delay = guard.due.values().min().map(|at| at.saturating_duration_since(now).min(timeout)).unwrap_or(timeout);
    if !delay.is_zero() { let _ = wake.wait_timeout(guard, delay); }
}
#[derive(Default)]
struct TrackedTurns {
    active: BTreeMap<String, AdmissionCurrentTurn>,
    prepared: BTreeMap<String, (uuid::Uuid, AdmissionCurrentTurn)>,
    active_preparations: BTreeMap<String, uuid::Uuid>,
}
fn turns() -> &'static std::sync::Mutex<TrackedTurns> {
    static TURNS: std::sync::OnceLock<std::sync::Mutex<TrackedTurns>> = std::sync::OnceLock::new();
    TURNS.get_or_init(Default::default)
}

/// Reserve the classification before submitting, so a fast native start/end
/// cannot be followed by a late RPC reply that resurrects the completed turn.
pub struct PreparedTurn { session: String, id: uuid::Uuid, submitted: bool }
pub fn prepare_turn(session: &str, kind: &str, ask_id: Option<String>) -> PreparedTurn {
    let id = uuid::Uuid::new_v4();
    turns().lock().unwrap_or_else(std::sync::PoisonError::into_inner).prepared.insert(
        session.into(), (id, AdmissionCurrentTurn { kind: kind.into(), ask_id }));
    PreparedTurn { session: session.into(), id, submitted: false }
}
impl PreparedTurn {
    pub fn submitted(mut self) { self.submitted = true; }
}
impl Drop for PreparedTurn {
    fn drop(&mut self) {
        if self.submitted { return; }
        let mut turns = turns().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if turns.prepared.get(&self.session).is_some_and(|(id, _)| *id == self.id) {
            turns.prepared.remove(&self.session);
        }
        if turns.active_preparations.get(&self.session) == Some(&self.id) {
            turns.active_preparations.remove(&self.session);
            turns.active.insert(self.session.clone(), AdmissionCurrentTurn { kind: "owner".into(), ask_id: None });
            changed(&self.session);
        }
    }
}
pub fn note_turn(session: &str, kind: &str, ask_id: Option<String>) {
    let mut turns = turns().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let value = AdmissionCurrentTurn { kind: kind.into(), ask_id };
    if let Some(active) = turns.active.get_mut(session) {
        if *active != value { *active = value; changed(session); }
    }
}
pub fn turn_started(session: &str) {
    let mut turns = turns().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let prepared = turns.prepared.remove(session).map(|(id, turn)| {
        turns.active_preparations.insert(session.into(), id);
        turn
    });
    if !turns.active.contains_key(session) || prepared.is_some() {
        turns.active.insert(session.into(), prepared.unwrap_or_else(|| AdmissionCurrentTurn { kind: "owner".into(), ask_id: None }));
        changed(session);
    }
}
fn owner_priorities() -> &'static std::sync::Mutex<std::collections::BTreeSet<String>> {
    static PRIORITIES: std::sync::OnceLock<std::sync::Mutex<std::collections::BTreeSet<String>>> = std::sync::OnceLock::new();
    PRIORITIES.get_or_init(Default::default)
}
pub fn owner_priority(session: &str) -> bool {
    owner_priorities().lock().unwrap_or_else(std::sync::PoisonError::into_inner).contains(session)
        || super::admission_wait::expired(session)
}
/// One-shot owner yields ("let the delegation results go first this time",
/// owner decision 2026-10-12). Like `owner_priorities` they live in memory
/// only and are lost on a daemon restart (the next ride-along-started turn
/// then grants the owner opportunity again).
fn owner_yields() -> &'static std::sync::Mutex<std::collections::BTreeSet<String>> {
    static YIELDS: std::sync::OnceLock<std::sync::Mutex<std::collections::BTreeSet<String>>> = std::sync::OnceLock::new();
    YIELDS.get_or_init(Default::default)
}
/// The owner waives the owner-first opportunity once: a pending one is
/// dropped, and the next completion of a tracked turn (whatever its kind)
/// consumes the yield without granting a new one; an owner turn start
/// (`owner_started`) also clears it. The 30 s liveness wait restarts from
/// zero, so ride-alongs get their idle head start again.
pub fn owner_yield(session: &str) {
    owner_yields().lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(session.into());
    owner_priorities().lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(session);
    super::admission_wait::clear(session);
    changed(session);
}
pub fn owner_yielded(session: &str) -> bool {
    owner_yields().lock().unwrap_or_else(std::sync::PoisonError::into_inner).contains(session)
}
/// Owner decision 1 (054, behind the input ledger switch): an idle agent
/// takes the owner's message before ride-alongs that are already eligible,
/// unless the owner yielded this turn (`queue/yield`). Reads the switch
/// (config.json at most every 5 s): call it outside the host fence.
pub fn owner_first(session: &str) -> bool {
    super::input_ledger::enabled() && !owner_yielded(session)
}
fn take_owner_yield(session: &str) -> bool {
    owner_yields().lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(session)
}
pub fn owner_started(session: &str) {
    super::admission_wait::clear(session);
    owner_priorities().lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(session);
    if take_owner_yield(session) { changed(session); }
}
pub fn turn_completed(session: &str) -> bool {
    let prior = {
        let mut turns = turns().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        turns.prepared.remove(session);
        turns.active_preparations.remove(session);
        turns.active.remove(session)
    };
    // Only a tracked turn consumes the yield: the repeated completion signals
    // (`thread/status/changed` idle after `turn/completed`) must not eat a
    // yield the owner gave while idle for the next ride-along turn.
    let yielded = prior.is_some() && take_owner_yield(session);
    let delivery = prior.as_ref().is_some_and(|turn| turn.kind == "delivery");
    if delivery && !yielded {
        owner_priorities().lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(session.into());
    }
    if prior.is_some() || yielded { changed(session); }
    delivery && !yielded
}
pub(crate) fn restore_lease_turn(session: &str, turn: &str, asks: &AskState) {
    let Some(lease) = asks.leases.get(session).filter(|lease| lease.turn_id.as_deref() == Some(turn)) else { return; };
    match &lease.holder {
        crate::asks::model::LeaseHolder::Ask { ask_id, .. } => note_turn(session, "ask", Some(ask_id.clone())),
        crate::asks::model::LeaseHolder::Event { .. } if !crate::asks::returns::is_next_step_event(&lease.native_message_id) => note_turn(session, "delivery", None),
        _ => {}
    }
}

pub(crate) fn current_turn(session: &str, asks: &AskState) -> Option<AdmissionCurrentTurn> {
    let active = turns().lock().unwrap_or_else(std::sync::PoisonError::into_inner).active.get(session).cloned();
    active.map(|turn| {
        match asks.leases.get(session) {
            Some(crate::asks::model::AdmissionLease { holder: crate::asks::model::LeaseHolder::Ask { ask_id, .. }, .. }) =>
                AdmissionCurrentTurn { kind: "ask".into(), ask_id: Some(ask_id.clone()) },
            Some(lease) if matches!(lease.holder, crate::asks::model::LeaseHolder::Event { .. })
                && !crate::asks::returns::is_next_step_event(&lease.native_message_id) =>
                AdmissionCurrentTurn { kind: "delivery".into(), ask_id: None },
            _ => turn,
        }
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn idle_owner_admission_retries_a_consumed_wake_only_for_unverified_ask_metadata() {
        use crate::management::v2::user_input::{parse_user_input_submit_params, UserInputRepository};

        let session = format!("cutex.admission-overview-{}", uuid::Uuid::new_v4());
        let other = format!("{session}-other");
        let root = std::env::temp_dir().join(&session);
        let queue = UserInputRepository::open(&root).unwrap();
        let input = parse_user_input_submit_params(&serde_json::json!({
            "clientUserMessageId":"idle", "origin":{"kind":"other","clientId":"desktop"},
            "strategy":"auto","input":[{"type":"text","text":"idle","text_elements":[]}]
        })).unwrap();
        // An absent store is allowed. A present but unverified one is not.
        assert!(queue.list_admission(&session).unwrap().1.is_empty());
        let asks = queue.ask_store();
        asks.with_state(|state| state.next_seq += 1).unwrap();
        // Enqueue requires a verified store. Simulate metadata becoming
        // unavailable after the durable enqueue but before the worker lists it.
        let _ = take_change(&session);
        queue.enqueue_from_submit(&session, "thread", "request", &input).unwrap();
        let db = rusqlite::Connection::open(root.join("asks/management-state.sqlite3")).unwrap();
        assert_eq!(db.execute("UPDATE hot_store_meta SET verified=0 WHERE store='asks' AND verified=1", []).unwrap(), 1);
        // Match run_admission: take the queue's change *before* listing.
        assert!(take_change(&session));
        let error = queue.list_admission(&session).unwrap_err().context("queue projection");
        assert!(error.is::<crate::asks::store::UnverifiedAskOverview>());
        assert!(!crate::asks::pause_admission::is_deferred(&error));
        let fallback = asks.legacy_overview().unwrap_err();
        assert!(fallback.is::<crate::asks::store::UnverifiedAskOverview>());
        let start = std::time::Instant::now();
        assert_eq!(retry_deferred(&session, &error), Some(1));
        let due = changes().0.lock().unwrap().due[&session];
        assert!(due >= start + ADMISSION_RETRY_DELAY);
        assert!(retry_deferred(&session, &fallback).is_some());
        assert_eq!(changes().0.lock().unwrap().due[&session], due);
        changed(&other);
        assert!(take_change(&other), "another session need not wait for this retry");
        assert_eq!(db.execute("UPDATE hot_store_meta SET verified=1 WHERE store='asks' AND verified=0", []).unwrap(), 1);
        // No fresh queue change, list, manual flush or owner request.
        std::thread::sleep(due.saturating_duration_since(std::time::Instant::now()));
        assert!(take_change(&session), "the only wake was lost");
        assert!(!take_change(&session), "duplicate retry");
        let (_, items, _, _) = queue.list_admission(&session).unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].client_user_message_id, "idle");
        admission_settled(&session);
        let _ = take_change(&session);

        // Unsupported formats, even with verified=0, remain hard errors.
        assert_eq!(db.execute("UPDATE hot_store_meta SET format_version=999, verified=0 WHERE store='asks'", []).unwrap(), 1);
        let bad = queue.list_admission(&session).unwrap_err();
        assert!(bad.to_string().contains("unsupported"), "{bad:#}");
        assert_eq!(retry_deferred(&session, &bad), None);
        assert_eq!(retry_deferred(&session, &anyhow::anyhow!("refusing unverified ask rows")), None);
        assert!(!changes().0.lock().unwrap().due.contains_key(&session));
        drop(db);
        drop(queue);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn idle_owner_admission_retry_coalesces_without_postponing_or_spinning() {
        let now = std::time::Instant::now();
        let due = now + super::ADMISSION_RETRY_DELAY;
        let mut changes = super::AdmissionChanges::default();
        changes.retry("image", now);
        for _ in 0..100 { changes.retry("image", now); }
        assert!(changes.take_ready(now).is_empty(), "deferred work must not hot-loop");
        assert_eq!(changes.take_ready(due), vec!["image"]);
        assert!(changes.take_ready(due + super::ADMISSION_RETRY_DELAY).is_empty(), "one wake only");
    }

    #[test]
    fn repeated_deferrals_back_off_and_success_resets() {
        use std::time::{Duration, Instant};

        let session = "cutex.admission-backoff";
        let mut changes = super::AdmissionChanges::default();
        let mut now = Instant::now();
        for (index, seconds) in [1, 1, 2, 4, 8, 8].into_iter().enumerate() {
            assert_eq!(changes.retry(session, now), index as u32 + 1);
            // run_admission settles an Ok result even if the flush deferred.
            changes.settle(session);
            assert!(changes.take_ready(now).is_empty());
            let due = now + Duration::from_secs(seconds);
            assert!(changes.take_ready(due - Duration::from_millis(1)).is_empty());
            assert_eq!(changes.take_ready(due), [session]);
            now = due;
        }
        // Another input arriving during a successful pass keeps its wake but
        // does not inherit the successful pass's earlier backoff.
        changes.due.insert(session.into(), now);
        changes.settle(session);
        assert_eq!(changes.take_ready(now), [session]);
        assert_eq!(changes.retry(session, now), 1);
        // A quiet minute also starts a fresh streak.
        now += super::ADMISSION_RETRY_STREAK_RESET;
        assert_eq!(changes.take_ready(now), [session]);
        assert_eq!(changes.retry(session, now), 1);
    }

    #[test]
    fn idle_owner_admission_fresh_change_overtakes_retry_and_unrelated_errors_do_not_retry() {
        let session = format!("cutex.admission-retry-{}", uuid::Uuid::new_v4());
        super::retry_deferred(&session, &anyhow::anyhow!("unrelated native failure"));
        assert!(!super::take_change(&session));
        assert!(!super::changes().0.lock().unwrap().due.contains_key(&session));
        super::retry_deferred(&session, &anyhow::Error::new(crate::asks::pause_admission::Deferred).context("projection"));
        assert!(!super::take_change(&session));
        super::changed(&session);
        assert!(super::take_change(&session), "fresh source changes need not wait for backoff");
        assert!(!super::take_change(&session));
    }
    use super::*;
    #[test]
    fn caller_perf_filter_before_sort_preserves_fifo_and_holds() {
        use crate::asks::model::{AttemptRecord, AttemptState, Hold, PausedBy};
        use crate::asks::store::tests::{new_ask, TARGET};
        let now = chrono::Utc::now();
        let mut state = AskState::default();
        let (template, _) = state.create_ask(new_ask("admission-perf", "fixture"), now).unwrap();
        state.asks.clear();
        for n in 0..2048 {
            let mut ask = template.clone();
            ask.ask_id = format!("ask-{n:04}");
            ask.seq = 2048 - n;
            if n % 128 != 0 { ask.target_cutex_session_id = "other-session".into(); }
            if n == 128 { ask.hold = Some(Hold::Paused { by: PausedBy::Owner }); }
            if n == 256 {
                ask.execution = ExecutionState::Running;
                let mut record = AttemptRecord::submitting(1, "m".into(), 1, now.to_rfc3339());
                record.state = AttemptState::Running;
                ask.attempts.push(record);
            }
            state.asks.insert(ask.ask_id.clone(), ask.into());
        }
        // Reference selection uses the previous all-row sort, independently
        // checking order and eligibility; unrelated sessions must never leak.
        let start = std::time::Instant::now();
        let mut previous: Vec<_> = state.asks.values().collect();
        previous.sort_by_key(|ask| ask.seq);
        let expected: Vec<_> = previous.into_iter().filter(|ask|
            ask.remote.is_none() && ask.target_cutex_session_id == TARGET
                && (ask.execution == ExecutionState::Queued || ask.resume_pending()))
            .map(|ask| ask.ask_id.clone()).collect();
        let old = start.elapsed();
        let start = std::time::Instant::now();
        let items = ask_items(&state, TARGET);
        let new = start.elapsed();
        assert_eq!(items.iter().map(|item| item.id.clone()).collect::<Vec<_>>(), expected);
        assert_eq!(items.len(), 15);
        assert_eq!(items.iter().find(|item| item.id == "ask-0128").unwrap().state, "paused");
        assert!(ask_items(&state, "unrelated-session").is_empty());
        eprintln!("ADMISSION_PERF rows=2048 previous_sorted=2048 projected_sorted=15 previous_selection_us={} new_complete_items_us={}", old.as_micros(), new.as_micros());
    }

    fn item(kind: &str, id: &str, second: u32) -> AdmissionItem {
        AdmissionItem { kind: kind.into(), id: id.into(), position: 0,
            enqueued_at: format!("2026-10-12T00:00:{second:02}Z"), state: "waiting".into(),
            hold: None, delivery_kind: None, label: None, included_notes: Vec::new() }
    }
    #[test]
    fn delivery_completion_gives_owner_one_opportunity_before_more_ridealongs() {
        let session = format!("admission-priority-{}", uuid::Uuid::new_v4());
        turn_started(&session);
        note_turn(&session, "delivery", None);
        assert!(!owner_priority(&session));
        assert!(turn_completed(&session));
        assert!(owner_priority(&session));
        // A repeated completion notification cannot consume the opportunity.
        assert!(!turn_completed(&session));
        assert!(owner_priority(&session));
        owner_started(&session);
        assert!(!owner_priority(&session));
        turn_started(&session);
        note_turn(&session, "owner", None);
        assert!(!turn_completed(&session));
        assert!(!owner_priority(&session));
    }

    /// Owner decision 2026-10-12: "let the delegation results go first this
    /// time" waives exactly one owner-first opportunity.
    #[test]
    fn owner_yield_during_a_delivery_turn_waives_the_next_owner_opportunity() {
        let session = format!("admission-yield-delivery-{}", uuid::Uuid::new_v4());
        turn_started(&session);
        note_turn(&session, "delivery", None);
        let _ = take_change(&session);
        owner_yield(&session);
        assert!(take_change(&session), "a yield publishes an admission change");
        assert!(owner_yielded(&session));
        owner_yield(&session);
        assert!(owner_yielded(&session), "a repeated yield is idempotent");
        assert!(!turn_completed(&session), "a yielded delivery completion grants no owner priority");
        assert!(!owner_yielded(&session), "the completion consumes the yield");
        assert!(!owner_priority(&session));
        assert!(take_change(&session));
        // The next ride-along-started turn grants the opportunity again.
        turn_started(&session);
        note_turn(&session, "delivery", None);
        assert!(turn_completed(&session));
        assert!(owner_priority(&session));
        owner_started(&session);
    }

    #[test]
    fn owner_yield_during_an_owner_turn_is_consumed_at_its_completion() {
        let session = format!("admission-yield-owner-{}", uuid::Uuid::new_v4());
        turn_started(&session);
        note_turn(&session, "owner", None);
        owner_yield(&session);
        // A repeated idle signal without a tracked turn does not consume it.
        assert!(!turn_completed(&session));
        assert!(!turn_completed(&session));
        assert!(!owner_yielded(&session));
        assert!(!owner_priority(&session));
        turn_started(&session);
        note_turn(&session, "delivery", None);
        assert!(turn_completed(&session), "the yield was spent on the owner turn");
        assert!(owner_priority(&session));
        owner_started(&session);
    }

    #[test]
    fn owner_yield_while_idle_survives_stray_completion_signals_and_owner_start_clears_it() {
        let session = format!("admission-yield-idle-{}", uuid::Uuid::new_v4());
        owner_yield(&session);
        assert!(!turn_completed(&session), "no tracked turn: an idle status signal");
        assert!(owner_yielded(&session));
        let _ = take_change(&session);
        owner_started(&session);
        assert!(!owner_yielded(&session));
        assert!(take_change(&session), "clearing the yield publishes a change");
        turn_started(&session);
        note_turn(&session, "delivery", None);
        assert!(turn_completed(&session));
        assert!(owner_priority(&session));
        owner_started(&session);
    }

    #[test]
    fn owner_yield_drops_a_pending_priority_and_the_liveness_bound() {
        let session = format!("admission-yield-pending-{}", uuid::Uuid::new_v4());
        turn_started(&session);
        note_turn(&session, "delivery", None);
        assert!(turn_completed(&session));
        assert!(owner_priority(&session));
        // An expired 30 s owner liveness wait also counts as owner priority;
        // the yield restarts it, so it does not re-grant priority at once.
        super::super::admission_wait::elapse_for_test(&session);
        owner_yield(&session);
        assert!(!owner_priority(&session));
        assert!(owner_yielded(&session));
        // The ride-along turn the yield let start consumes it without a grant.
        turn_started(&session);
        note_turn(&session, "delivery", None);
        assert!(!turn_completed(&session));
        assert!(!owner_priority(&session));
        assert!(!owner_yielded(&session));
        super::super::admission_wait::clear(&session);
    }

    #[test]
    fn prepared_turn_cannot_be_resurrected_by_late_submit_response() {
        let session = format!("admission-fast-turn-{}", uuid::Uuid::new_v4());
        let prepared = prepare_turn(&session, "delivery", None);
        assert!(current_turn(&session, &AskState::default()).is_none());
        turn_started(&session);
        assert_eq!(current_turn(&session, &AskState::default()).unwrap().kind, "delivery");
        assert!(turn_completed(&session));
        prepared.submitted();
        note_turn(&session, "delivery", None);
        assert!(current_turn(&session, &AskState::default()).is_none());
        owner_started(&session);
    }

    #[test]
    fn prepared_turn_handles_delayed_start_and_rejected_submission() {
        let session = format!("admission-delayed-turn-{}", uuid::Uuid::new_v4());
        prepare_turn(&session, "delivery", None).submitted();
        turn_started(&session);
        assert_eq!(current_turn(&session, &AskState::default()).unwrap().kind, "delivery");
        turn_completed(&session);
        owner_started(&session);
        {
            let _rejected = prepare_turn(&session, "delivery", None);
            turn_started(&session);
        }
        assert_eq!(current_turn(&session, &AskState::default()).unwrap().kind, "owner");
        turn_completed(&session);
    }

    #[test]
    fn next_step_event_lease_does_not_change_running_owner_turn_kind() {
        let session = format!("admission-next-step-turn-{}", uuid::Uuid::new_v4());
        turn_started(&session);
        let mut asks = AskState::default();
        asks.leases.insert(session.clone(), crate::asks::model::AdmissionLease {
            cutex_session_id: session.clone(), holder: crate::asks::model::LeaseHolder::Event { event_id: "event".into() },
            native_message_id: "cutex-ask-soon-message".into(), runtime_generation: 1, turn_id: Some("owner-turn".into()), since: "2026-10-12T00:00:00Z".into(),
        });
        assert_eq!(current_turn(&session, &asks).unwrap().kind, "owner");
        assert!(!turn_completed(&session));
        assert!(!owner_priority(&session));
    }

    #[test]
    fn restored_exclusive_event_keeps_completion_owner_opportunity() {
        let session = format!("restored-event-{}", uuid::Uuid::new_v4());
        let mut state = AskState::default();
        state.leases.insert(session.clone(), crate::asks::model::AdmissionLease {
            cutex_session_id: session.clone(), holder: crate::asks::model::LeaseHolder::Event { event_id: "event".into() },
            native_message_id: "cutex-ask-event-1".into(), runtime_generation: 1,
            turn_id: Some("turn".into()), since: chrono::Utc::now().to_rfc3339(),
        });
        turn_started(&session);
        restore_lease_turn(&session, "turn", &state);
        assert!(turn_completed(&session));
        assert!(owner_priority(&session));
        owner_started(&session);
    }

    #[test]
    fn order_revision_tracks_only_numbered_membership_and_order() {
        let mut registry = StoredAdmission::default();
        let initial = registry.sync(vec![item("owner", "a", 1), item("ask", "b", 2)]).unwrap();
        let mut changed = initial.items.clone();
        changed[0].state = "paused".into();
        changed[1].hold = Some("paused".into());
        changed[1].included_notes.push(AdmissionNote { label: "Passive tell".into() });
        let updated = registry.sync(changed).unwrap();
        assert!(updated.revision > initial.revision);
        assert_eq!(updated.order_revision, initial.order_revision);
        registry.move_owner("a", None, true).unwrap();
        assert_eq!(registry.snapshot.order_revision, initial.order_revision + 1);
        registry.move_owner("a", None, true).unwrap();
        assert_eq!(registry.snapshot.order_revision, initial.order_revision + 1);
        registry.remove_owner("a").unwrap();
        assert_eq!(registry.snapshot.order_revision, initial.order_revision + 2);
        let remaining = registry.snapshot.items.clone();
        registry.sync(remaining).unwrap();
        assert_eq!(registry.snapshot.order_revision, initial.order_revision + 2);
        let mut legacy = serde_json::to_value(&registry).unwrap();
        legacy["snapshot"].as_object_mut().unwrap().remove("orderRevision");
        let mut restored: StoredAdmission = serde_json::from_value(legacy).unwrap();
        assert_eq!(restored.snapshot.order_revision, 0);
        restored.sync(Vec::new()).unwrap();
        assert_eq!(restored.snapshot.order_revision, 1);
    }

    #[test]
    fn retired_keys_are_collected_and_review_uses_original_time() {
        let mut registry = StoredAdmission::default();
        registry.sync(vec![item("owner", "a", 1), item("owner", "c", 3)]).unwrap();
        let approved = registry.sync_approved(vec![item("owner", "a", 1), item("ask", "b", 2), item("owner", "c", 3)], &["b".to_string()].into()).unwrap();
        assert_eq!(approved.items.iter().map(|i| i.id.as_str()).collect::<Vec<_>>(), ["a", "b", "c"]);
        registry.sync(vec![item("owner", "c", 3)]).unwrap();
        assert_eq!(registry.keys.len(), 1);
        let reopened: StoredAdmission = serde_json::from_slice(&serde_json::to_vec(&registry).unwrap()).unwrap();
        assert_eq!(reopened.snapshot, registry.snapshot);
    }
    /// Owner decision 2026-10-12: after a stop no ride-along starts a turn
    /// (not even after the 30 s owner liveness bound), the hold survives a
    /// restart, and queue resume or an owner message releases it.
    #[test]
    fn owner_stop_holds_ridealongs_across_restart_until_released() {
        use crate::asks::control;
        let root = std::env::temp_dir().join(format!("cutex-v2-stop-hold-{}", uuid::Uuid::new_v4()));
        let session = format!("stop-hold-{}", uuid::Uuid::new_v4());
        let queue = super::super::user_input::UserInputRepository::open(&root).unwrap();
        let asks = queue.ask_store();
        let incoming = asks.with_state(|state| {
            let now = chrono::Utc::now();
            let mut returned = crate::asks::store::tests::new_ask("returned", "returned result");
            returned.requester = crate::asks::model::Requester::Agent { cutex_session_id: session.clone(), name: None };
            let returned = state.create_ask(returned, now).unwrap().0;
            crate::asks::delivery::record_answer_delivery(state, &returned, "answer", now).unwrap();
            let mut incoming = crate::asks::store::tests::new_ask("incoming", "new delegation");
            incoming.target_cutex_session_id = session.clone();
            state.create_ask(incoming, now).unwrap().0.ask_id
        }).unwrap();
        let may_start = |queue: &super::super::user_input::UserInputRepository, id: &str| {
            let state = queue.ask_store().snapshot().unwrap();
            delivery_may_start_with(queue, &session, id, &state).unwrap()
        };
        let before = queue.list_admission(&session).unwrap().3;
        let answer = before.next_step[0].id.clone();
        assert_eq!(before.next_step[0].held, None);
        assert!(before.ridealongs_held.is_none());
        assert!(may_start(&queue, &answer), "an idle answer starts a turn without a stop");
        assert!(!queue.owner_may_start(&session, None).unwrap(), "idle ride-alongs go first");

        asks.with_state(|state| control::owner_stop(state, &session, chrono::Utc::now())).unwrap();
        let held = queue.list_admission(&session).unwrap().3;
        assert!(held.revision > before.revision);
        assert_eq!(held.ridealongs_held.as_deref(), Some("ownerStop"));
        assert_eq!(held.next_step[0].held.as_deref(), Some("ownerStop"));
        assert!(!held.next_step[0].eligible);
        let ask = held.items.iter().find(|item| item.id == incoming).unwrap();
        assert_eq!(ask.state, "paused", "a new delegation to the stopped agent waits too");
        assert!(!may_start(&queue, &answer));
        // An owner message is not blocked by the held ride-alongs.
        assert!(queue.owner_may_start(&session, None).unwrap());
        // The liveness bound never releases a held ride-along.
        super::super::admission_wait::elapse_for_test(&session);
        assert!(owner_priority(&session));
        assert!(!may_start(&queue, &answer));
        owner_started(&session);
        // The desktop sees it in the documented contract.
        let (revision, items, pause, admission) = queue.list_admission(&session).unwrap();
        let (paused, pause) = super::super::queue_pause::pause_fields(pause.as_ref());
        let result = serde_json::json!({ "revision": revision, "items": items, "admission": admission,
            "paused": paused, "pause": pause, "asksPaused": control::pause_json(asks.snapshot().unwrap().pauses.get(&session)) });
        assert_eq!(result["admission"]["ridealongsHeld"], "ownerStop");
        assert_eq!(result["admission"]["nextStep"][0]["held"], "ownerStop");
        assert_eq!(result["asksPaused"]["origin"], "ownerStop");
        super::super::contract_validation::validate_cutex_response(&serde_json::json!({
            "contractVersion": 2, "requestId": "request-1", "cutexSessionId": session,
            "cutex": { "method": "cutex/userInput/queue/list", "result": result },
        })).unwrap();

        // Restart: a fresh repository on the same files keeps the hold.
        drop(queue);
        let reopened = super::super::user_input::UserInputRepository::open(&root).unwrap();
        assert!(!may_start(&reopened, &answer));
        assert_eq!(reopened.list_admission(&session).unwrap().3.ridealongs_held.as_deref(), Some("ownerStop"));
        // A message the owner only queues releases nothing.
        reopened.ask_store().with_state(|state| control::owner_message(state, &session, "queued", chrono::Utc::now())).unwrap();
        assert!(!may_start(&reopened, &answer));

        // Queue resume releases it: the answer may start a turn again.
        reopened.ask_store().with_state(|state| control::release_stop_hold(state, &session, "resumed", chrono::Utc::now())).unwrap();
        let released = reopened.list_admission(&session).unwrap().3;
        assert!(released.ridealongs_held.is_none());
        assert_eq!(released.next_step[0].held, None);
        assert_eq!(released.items.iter().find(|item| item.id == incoming).unwrap().state, "waiting");
        assert!(may_start(&reopened, &answer));

        // Stop again, then an owner Auto message starts a turn: the hold ends,
        // so the answer joins / follows that turn by the nextStep rules.
        reopened.ask_store().with_state(|state| control::owner_stop(state, &session, chrono::Utc::now())).unwrap();
        assert!(!may_start(&reopened, &answer));
        reopened.ask_store().with_state(|state| control::owner_message(state, &session, "started", chrono::Utc::now())).unwrap();
        assert!(reopened.list_admission(&session).unwrap().3.ridealongs_held.is_none());
        assert!(may_start(&reopened, &answer));
        super::super::admission_wait::clear(&session);
        let _ = std::fs::remove_dir_all(root);
    }

    /// Owner decision 1 (054, input ledger switch): an idle agent takes the
    /// owner's message before an eligible ride-along; a waiting owner item
    /// holds the ride-along back; the owner's yield restores today's order;
    /// with the switch off nothing changes (ride-along first,
    /// `rideAlongAhead` in the ledger only).
    #[test]
    fn decision_one_owner_goes_before_eligible_ridealongs_behind_the_switch() {
        use super::super::input_ledger::pin_enabled;
        use super::super::user_input::{OwnerStart, UserInputOrigin, UserInputOriginKind, UserInputStrategy, UserInputSubmitParams};
        let root = std::env::temp_dir().join(format!("cutex-v2-owner-first-{}", uuid::Uuid::new_v4()));
        let session = format!("owner-first-{}", uuid::Uuid::new_v4());
        let queue = super::super::user_input::UserInputRepository::open(&root).unwrap();
        queue.ask_store().with_state(|state| {
            let now = chrono::Utc::now();
            let mut returned = crate::asks::store::tests::new_ask("returned", "returned result");
            returned.requester = crate::asks::model::Requester::Agent { cutex_session_id: session.clone(), name: None };
            let returned = state.create_ask(returned, now).unwrap().0;
            crate::asks::delivery::record_answer_delivery(state, &returned, "answer", now).unwrap();
        }).unwrap();
        let answer = queue.list_admission(&session).unwrap().3.next_step[0].id.clone();
        let may_start = |id: &str| {
            let state = queue.ask_store().snapshot().unwrap();
            delivery_may_start_with(&queue, &session, id, &state).unwrap()
        };

        let pin = pin_enabled(Some(false));
        assert_eq!(queue.owner_start_with_reason(&session, None).unwrap(), (OwnerStart::Blocked, "rideAlongAhead"));
        assert!(may_start(&answer));
        super::super::admission_wait::clear(&session);

        pin.set(Some(true));
        assert!(queue.owner_may_start(&session, None).unwrap(), "decision 1: the owner first");
        assert!(may_start(&answer), "no owner input waiting: the ride-along may go");
        let params = UserInputSubmitParams {
                interrupt_send: None,
            client_user_message_id: "owner-1".into(),
            origin: UserInputOrigin { kind: UserInputOriginKind::Backend, client_id: "c".into() },
            strategy: UserInputStrategy::Queue,
            input: vec![serde_json::json!({"type": "text", "text": "hi"})],
            expected_turn_id: None,
            join_delegation: None,
        };
        queue.enqueue(&session, "thread", "request-1", &params).unwrap();
        let owner_item = queue.list(&session).unwrap().1[0].queue_id.clone();
        assert!(queue.owner_may_start(&session, Some(&owner_item)).unwrap());
        assert!(!may_start(&answer), "the waiting owner item goes first");
        owner_yield(&session);
        assert!(!queue.owner_may_start(&session, Some(&owner_item)).unwrap(), "a yield lets the ride-along go first");
        assert!(may_start(&answer));
        owner_started(&session);

        drop(pin);
        super::super::admission_wait::clear(&session);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn owner_message_passes_a_queued_director_request_at_turn_end() {
        let session = format!("director-queue-{}", uuid::Uuid::new_v4());
        let id = format!("{}fixture", crate::member_requests::DIRECTOR_WAKE_PREFIX);
        let mut admission = AdmissionSnapshot::default();
        let mut queued: AdmissionNextStep = serde_json::from_value(serde_json::json!({
            "id": id, "deliveryKind": "alarm", "enqueuedAt": "2026-12-20T00:00:00Z", "timing": "afterTurn"
        })).unwrap();
        queued.eligible = true;
        admission.next_step.push(queued);
        let state = AskState::default();
        assert!(delivery_may_start_first(&session, &id, &state, false, &admission));
        admission.items.push(item("owner", "later-owner-message", 2));
        assert!(!delivery_may_start_first(&session, &id, &state, false, &admission));
        admission.items.clear();
        assert!(delivery_may_start_first(&session, &id, &state, false, &admission));
    }

    /// An explicit delegation pause holds ask results only (`ownerPause`);
    /// a stop holds bus ride-alongs as well.
    #[test]
    fn ridealong_held_reason_follows_the_pause_kind() {
        use crate::asks::control;
        let mut state = AskState::default();
        let now = chrono::Utc::now();
        assert_eq!(ridealong_held(&state, "s", true), None);
        control::owner_pause(&mut state, "s", now);
        assert_eq!(ridealong_held(&state, "s", true).as_deref(), Some("ownerPause"));
        assert_eq!(ridealong_held(&state, "s", false), None);
        control::owner_stop(&mut state, "s", now);
        assert_eq!(ridealong_held(&state, "s", true).as_deref(), Some("ownerStop"));
        assert_eq!(ridealong_held(&state, "s", false).as_deref(), Some("ownerStop"));
    }

    #[test]
    fn fractions_can_be_subdivided_without_renumbering() {
        let left = vec![32767];
        let mut right = vec![32768];
        for _ in 0..4096 { let next = between(&left, Some(&right)); assert!(left < next && next < right); right = next; }
    }
}

//! Independent startup recovery for a replaced ledger and records of an old process.
use super::*;
use std::collections::VecDeque;

const MAX_ATTEMPTS: u32 = 6;

struct Retries<T> {
    items: BTreeMap<(Instant, u64), (T, RecoveryBackoff)>,
    sequence: u64,
}

impl<T> Default for Retries<T> {
    fn default() -> Self {
        Self { items: BTreeMap::new(), sequence: 0 }
    }
}

impl<T> Retries<T> {
    fn defer(&mut self, item: T, mut retry: RecoveryBackoff, now: Instant) {
        let at = retry.failed(now);
        self.sequence += 1;
        self.items.insert((at, self.sequence), (item, retry));
    }

    fn pop_due(&mut self, now: Instant) -> Option<(T, RecoveryBackoff)> {
        let ((at, _), _) = self.items.first_key_value()?;
        if *at > now { return None; }
        self.items.pop_first().map(|(_, entry)| entry)
    }
}

#[derive(Debug)]
enum RestartItem {
    Actions(String),
    Record {
        session: String,
        id: String,
        state: InputState,
        since: String,
        attempt: u64,
        generation: Option<u64>,
    },
}

impl RestartItem {
    fn record(record: &InputRecord) -> Self {
        Self::Record {
            session: record.cutex_session_id.clone(),
            id: record.input_id.clone(),
            state: record.state,
            since: record.since.clone(),
            attempt: record.attempt,
            generation: record.runtime_generation,
        }
    }

    fn current(&self, ledger: &InputLedger) -> anyhow::Result<Option<InputRecord>> {
        let Self::Record { session, id, state, since, attempt, generation } = self else {
            return Ok(None);
        };
        Ok(ledger.get(session, std::slice::from_ref(id))?.records.pop().filter(|record| {
            record.state == *state && record.since == *since && record.attempt == *attempt
                && record.runtime_generation == *generation
        }))
    }
}

pub(super) struct RestartRecovery {
    cursor: Option<Option<(String, String)>>,
    refreshed: Option<String>,
    page_retry: RecoveryBackoff,
    retry: Retries<RestartItem>,
}

impl Default for RestartRecovery {
    fn default() -> Self {
        Self {
            cursor: Some(None),
            refreshed: None,
            page_retry: RecoveryBackoff::default(),
            retry: Retries::default(),
        }
    }
}

impl RestartRecovery {
    pub(super) fn step(
        &mut self,
        ledger: &InputLedger,
        stores: &dyn OwnerStores,
        reconnect_checks: &mut BTreeSet<String>,
        process_started: DateTime<Utc>,
        now: DateTime<Utc>,
        tick: Instant,
    ) {
        for _ in 0..BATCH {
            let Some((item, retry)) = self.retry.pop_due(tick) else { break };
            let outcome = match &item {
                RestartItem::Actions(session) => refresh_actions(ledger, session),
                RestartItem::Record { .. } => item.current(ledger).and_then(|current| {
                    if let Some(record) = current {
                        apply_restart(ledger, &record, restart_decision(&record, stores), stores, reconnect_checks, now)?;
                    }
                    Ok(())
                }),
            };
            if let Err(error) = outcome {
                self.defer(ledger, item, retry, tick, error);
            }
        }
        let Some(cursor) = self.cursor.as_ref() else { return };
        if !self.page_retry.ready(tick) { return; }
        let page = match ledger.unsettled_page(cursor.as_ref(), BATCH) {
            Ok(page) => page,
            Err(error) => {
                eprintln!("cutex input ledger: restart page unavailable: {error}");
                self.page_retry.failed(tick);
                return;
            }
        };
        self.page_retry = RecoveryBackoff::default();
        for session in restart_refresh_sessions(&page, self.refreshed.as_deref()) {
            if let Err(error) = refresh_actions(ledger, session) {
                self.defer(ledger, RestartItem::Actions(session.to_owned()), RecoveryBackoff::default(), tick, error);
            }
            self.refreshed = Some(session.to_owned());
        }
        for record in &page {
            let decision = restart_next(record, stores, process_started);
            if let Err(error) = apply_restart(ledger, record, decision, stores, reconnect_checks, now) {
                self.defer(ledger, RestartItem::record(record), RecoveryBackoff::default(), tick, error);
            }
        }
        self.cursor = page.last().filter(|_| page.len() == BATCH)
            .map(|last| Some((last.cutex_session_id.clone(), last.input_id.clone())));
    }

    fn defer(
        &mut self,
        ledger: &InputLedger,
        item: RestartItem,
        retry: RecoveryBackoff,
        now: Instant,
        error: anyhow::Error,
    ) {
        if retry.failures + 1 < MAX_ATTEMPTS {
            self.retry.defer(item, retry, now);
            return;
        }
        let fallback = item.current(ledger).and_then(|current| {
            if let Some(record) = current.filter(|r| r.kind == InputKind::Owner && r.state == InputState::Sending) {
                apply_transition(ledger, &record, Next::uncertain("outcomeUnknown"))?;
            }
            Ok(())
        });
        eprintln!("cutex input ledger: restart recovery exhausted for {item:?}: {error:#}; fallback={fallback:?}");
    }
}

fn apply_restart(
    ledger: &InputLedger,
    record: &InputRecord,
    decision: Restart,
    stores: &dyn OwnerStores,
    reconnect_checks: &mut BTreeSet<String>,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    match decision {
        Restart::Skip => {}
        Restart::ReconnectCheck => { reconnect_checks.insert(record.cutex_session_id.clone()); }
        Restart::Apply(next) => { apply_transition(ledger, record, next)?; }
        Restart::Drift => drift_one(ledger, record, stores, now)?,
        Restart::Retry => anyhow::bail!("owner delivery read failed"),
    }
    Ok(())
}

fn refresh_actions(ledger: &InputLedger, session: &str) -> anyhow::Result<()> {
    let change = ledger.refresh_open_actions(session)?;
    il::publish_delivery(session, &change)?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
enum LossItem {
    Bus,
    Asks,
    Owner(String),
    Reset(String),
}

struct LossWork {
    id: i64,
    pending: VecDeque<LossItem>,
    retry: Retries<LossItem>,
    incomplete: bool,
}

impl LossWork {
    fn new(id: i64, sessions: Vec<String>) -> Self {
        let mut pending = VecDeque::from([LossItem::Bus, LossItem::Asks]);
        pending.extend(sessions.into_iter().map(LossItem::Owner));
        Self { id, pending, retry: Retries::default(), incomplete: false }
    }

    fn step(&mut self, now: Instant, mut run: impl FnMut(&LossItem) -> anyhow::Result<()>) {
        for _ in 0..BATCH {
            let Some((item, retry)) = self.retry.pop_due(now).or_else(|| {
                self.pending.pop_front().map(|item| (item, RecoveryBackoff::default()))
            }) else { break };
            if let Err(error) = run(&item) {
                if retry.failures + 1 < MAX_ATTEMPTS {
                    self.retry.defer(item, retry, now);
                    continue;
                }
                eprintln!("cutex input ledger: loss {} recovery exhausted for {item:?}: {error:#}", self.id);
                self.incomplete = true;
            }
            if let LossItem::Owner(session) = item {
                // A failed owner read does not hide the new epoch from that client forever.
                self.pending.push_front(LossItem::Reset(session));
            }
        }
    }

    fn done(&self) -> bool {
        self.pending.is_empty() && self.retry.items.is_empty()
    }
}

#[derive(Default)]
pub(super) struct LossRecovery {
    work: Option<LossWork>,
    retry: RecoveryBackoff,
    skipped: BTreeSet<i64>,
    done: bool,
}

impl LossRecovery {
    pub(super) fn step(&mut self, ledger: &InputLedger) {
        let now = Instant::now();
        if self.done || !self.retry.ready(now) { return; }
        if let Err(error) = self.step_inner(ledger, now) {
            eprintln!("cutex input ledger: loss recovery: {error:#}");
            self.retry.failed(now);
        } else {
            self.retry = RecoveryBackoff::default();
        }
    }

    fn step_inner(&mut self, ledger: &InputLedger, now: Instant) -> anyhow::Result<()> {
        if self.work.is_none() {
            let Some(loss) = ledger.pending_losses()?.into_iter().find(|loss| !self.skipped.contains(&loss.id)) else {
                self.done = true;
                return Ok(());
            };
            self.work = Some(LossWork::new(loss.id, local_sessions()?));
        }
        let work = self.work.as_mut().expect("initialized");
        work.step(now, |item| {
            match item {
                LossItem::Bus => { super::super::agent_bus_state::agent_bus_message_repository()?.input_ledger_backfill()?; }
                LossItem::Asks => { crate::asks::ledger::rebuild_open(&crate::asks::store::AskStore::open_default()?)?; }
                LossItem::Owner(session) => rebuild_owner(ledger, session)?,
                LossItem::Reset(session) => announce_reset(session)?,
            }
            Ok(())
        });
        if work.done() {
            if work.incomplete {
                // Keep the loss durable for a future start without replaying healthy
                // sources on this engine's later passes.
                self.skipped.insert(work.id);
            } else {
                ledger.loss_handled(work.id)?;
            }
            self.work = None;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "input_ledger_recovery_tests.rs"]
mod tests;

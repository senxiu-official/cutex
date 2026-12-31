//! Blocking control receipts only. The outer operation builds a disposable
//! AskState draft. It must not reserve another resource, perform an RPC,
//! write another store or publish anything from that draft. Ordinary FnOnce
//! reservations deliberately stay on the ordinary writer.
use super::{
    admission_metrics::{self, Reason},
    diagnostics, AskError, AskState, AskStore, CommitWriter, SnapshotRead, WriteReclaim,
};
use crate::agent_management::AgentManagementSnapshot;
use crate::asks::automatic_gate::resume::AfterCommit;
use crate::asks::routing_policy::integration::{
    preparation_busy, with_authority, with_queued_authority,
};
use crate::management::v2::{
    control_timing::{Path, Stage, Trace},
    hot_store::{self, ask_changes},
    user_input::{AskSyncWait, UserInputRepository},
};
use crate::store::db::{WriteBusy, WriterTurn, BUSY_TIMEOUT};
use anyhow::Context;
use rusqlite::{Connection, ErrorCode};
use serde_json::Value;
use std::sync::Arc;
use std::time::Instant;

fn unavailable(error: anyhow::Error) -> AskError {
    AskError::new("persistence_unavailable", format!("{error:#}"))
}

// These probes never enter a commit. The owner worker may yield and
// requeue after exhausting its wait budget, unlike an ambiguous write.
fn probe_error(error: anyhow::Error) -> AskError {
    if crate::management::v2::delegations::control_queue::dispatching()
        && error.downcast_ref::<rusqlite::Error>().is_some_and(|e| {
            matches!(
                e.sqlite_error_code(),
                Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
            )
        })
    {
        return preparation_busy();
    }
    unavailable(error)
}

// Field order is deliberate. On any early exit, SQLite rolls back before
// the time samples finish. On success the commit consumes the transaction
// and the two spans end before ledger enqueue or cache publication.
pub(super) struct TimedTransaction<'db> {
    pub(super) tx: crate::platform::lock_accounting::runtime::Immediate<'db>,
    _control: Option<admission_metrics::Span>,
    _all: admission_metrics::Span,
}

impl<'db> TimedTransaction<'db> {
    // prepare_ask_writer left this connection at zero busy timeout.
    // Only a failed BEGIN can defer. Commit failures are always errors.
    pub(super) fn try_admission(db: &'db mut Connection) -> anyhow::Result<Option<Self>> {
        match crate::platform::lock_accounting::runtime::Immediate::begin(db, "asks_immediate") {
            Ok(tx) => Ok(Some(Self {
                tx,
                _control: None,
                _all: admission_metrics::Phase::AskWriteTransaction.start(),
            })),
            Err(e) if matches!(e.sqlite_error_code(),
                Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub(super) fn commit(
        self,
        generation: u64,
        changes: &[hot_store::RowChange],
    ) -> anyhow::Result<ask_changes::Position> {
        hot_store::commit_ask_rows(self.tx, generation, changes)
    }
}

pub(in crate::asks) enum PauseAttempt<T> {
    Completed(T),
    Busy,
    NeedsQueue,
}

/// All potentially blocking store preparation is owned by the caller of the
/// authority fence. The prepared writer cannot migrate or wait for another lock.
pub(in crate::asks) struct PreparedPause<'a> {
    store: &'a AskStore,
    file: Option<std::fs::File>,
    db: Connection,
    queue: Option<&'a UserInputRepository>,
    position: Option<ask_changes::Position>,
    reclaim: WriteReclaim,
    timing: Trace,
    ledger: bool,
}

impl PreparedPause<'_> {
    pub(in crate::asks) fn apply<T>(
        &mut self,
        check: impl FnOnce(&AskState) -> anyhow::Result<()>,
        edit: impl FnOnce(&mut AskState) -> T,
    ) -> anyhow::Result<PauseAttempt<T>> {
        let Some(_lock) = diagnostics::LockGuard::try_acquire_exclusive(
            self.file.take().context("pause writer already used")?,
            diagnostics::Operation::Write,
        )? else {
            return Ok(PauseAttempt::Busy);
        };
        let tx = match crate::platform::lock_accounting::runtime::Immediate::begin(&mut self.db, "asks_immediate") {
            Ok(tx) => tx,
            Err(error) if matches!(error.sqlite_error_code(),
                Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)) => return Ok(PauseAttempt::Busy),
            Err(error) => return Err(error.into()),
        };
        let current = ask_changes::verified_position(&tx)?;
        if current != self.position {
            return Ok(PauseAttempt::Busy);
        }
        if current.is_none() {
            if self.store.state_path().try_exists()? {
                return Ok(PauseAttempt::Busy);
            }
            anyhow::ensure!(ask_changes::confirmed_absent(&tx)?, "refusing unverified ask rows");
        }
        check(self.reclaim.before.as_deref().expect("prepared pause snapshot"))?;
        let timed = TimedTransaction {
            tx,
            _control: Some(admission_metrics::Phase::AskControlTransaction.start()),
            _all: admission_metrics::Phase::AskWriteTransaction.start(),
        };
        let result = self.store.apply_draft(
            &mut self.reclaim,
            current.map_or(0, |position| position.generation),
            || Ok(Some(CommitWriter::Pinned(timed, self.queue, None))),
            self.ledger,
            &mut self.timing,
            edit,
        )?;
        Ok(match result {
            Ok(value) => PauseAttempt::Completed(value),
            Err(super::DraftWait::Owner(AskSyncWait::Open)) => PauseAttempt::NeedsQueue,
            Err(super::DraftWait::Owner(AskSyncWait::Writer(_))) => PauseAttempt::Busy,
            Err(super::DraftWait::Management) => unreachable!("pause transaction already pinned"),
        })
    }
}

impl AskStore {
    pub(in crate::asks) fn with_prepared_pa_pause<T>(
        &self,
        attempt: impl Fn(&mut PreparedPause<'_>) -> anyhow::Result<PauseAttempt<T>>,
    ) -> anyhow::Result<Option<T>> {
        let database = self.database_path();
        let mut queue = None;
        loop {
            let run = || -> anyhow::Result<_> {
                if self.state_path().try_exists()? && ask_changes::current(&database)?.is_none() {
                    self.prepare_gate_store()?;
                }
                let warm = ask_changes::with_read_snapshot(&database, |db, position| {
                    let state = Self::lookup_hot_snapshot(
                        db, &database, position.clone(), Self::hot_cache_entry(&database),
                        SnapshotRead::WithArchive,
                    )?;
                    Ok((position, state))
                })?;
                let (position, before) = warm.map_or_else(
                    || (None, Arc::new(AskState::default())),
                    |(position, state)| (Some(position), state),
                );
                std::fs::create_dir_all(self.dir())?;
                let mut reclaim = WriteReclaim::default();
                reclaim.before = Some(before);
                let mut writer = PreparedPause {
                    store: self,
                    file: Some(self.lock_file()?),
                    db: hot_store::prepare_ask_writer(&database, false)?,
                    queue: queue.as_ref(),
                    position,
                    reclaim,
                    timing: Trace::new(Path::AsksStoreWrite),
                    ledger: crate::management::v2::input_ledger::enabled(),
                };
                #[cfg(test)]
                super::reader_safety_tests::before_writer_lock();
                let result = attempt(&mut writer);
                match &result {
                    Ok(PauseAttempt::Completed(_)) => writer.timing.status(200),
                    Ok(_) => writer.timing.status(503),
                    Err(_) => writer.timing.status(500),
                }
                result
            };
            match run() {
                Err(error) if ask_changes::PauseReader::busy(&error) => return Ok(None),
                Err(error) => return Err(error),
                Ok(PauseAttempt::Completed(value)) => return Ok(Some(value)),
                Ok(PauseAttempt::Busy) => return Ok(None),
                Ok(PauseAttempt::NeedsQueue) => {
                    anyhow::ensure!(queue.is_none(), "prepared pause could not open owner queue");
                    queue = Some(self.queue_repository()?);
                }
            }
        }
    }
}

enum Wait {
    Authority,
    File,
    Hot(rusqlite::Error),
    Refresh,
    Owner(AskSyncWait),
}

pub(crate) struct ControlAttempt(Result<Result<(Value, AfterCommit), AskError>, Wait>);

impl ControlAttempt {
    fn completed(result: Result<Value, AskError>) -> Self {
        Self(Ok(result.map(|value| (value, AfterCommit::default()))))
    }

    // A discarded draft must not leave a reopen hint for a later retry,
    // particularly if that retry returns another writer's existing receipt.
    pub(crate) fn with_reopens(mut self, hints: AfterCommit) -> Self {
        if let Ok(Ok((_, slot))) = &mut self.0 {
            *slot = hints;
        }
        self
    }
}

pub(crate) struct ControlWriter<'a> {
    store: &'a AskStore,
    records: &'a [&'a str],
    prepared: Option<Prepared<'a>>,
}

// Only retain one queue position. Never block for another lock with a
// file guard or lease in hand, even during authority revalidation.
#[derive(Clone, Copy)]
enum Priority {
    File,
    Owner,
}

enum Turn<'a> {
    File(diagnostics::LockGuard, ask_changes::Position, Arc<AskState>),
    Owner(WriterTurn<'a>),
}

struct Prepared<'a> {
    turn: Option<Turn<'a>>,
    file: std::fs::File,
    db: &'a mut Connection,
    queue: Option<&'a UserInputRepository>,
    position: ask_changes::Position,
    reclaim: &'a mut WriteReclaim,
    timing: &'a mut Trace,
    ledger: bool,
}

impl ControlWriter<'_> {
    /// Consume this attempt only after checking authority. A conflict on the
    /// owner BEGIN can discard the in-memory plan, never a committed effect.
    pub(crate) fn plan(
        self,
        edit: impl FnOnce(&mut AskState) -> Result<Value, AskError>,
    ) -> Result<ControlAttempt, AskError> {
        if self.prepared.is_none() {
            let result = self
                .store
                .with_records(self.records, edit)
                .map_err(unavailable)?;
            return Ok(ControlAttempt::completed(result));
        }
        self.plan_checked(|_| Ok(()), |state, ()| edit(state))
    }

    /// Approval and grant project lookups are prerequisites. Resolve them
    /// from the final pinned state, including after a rebase. A failed
    /// prerequisite must not even run the ordinary derived maintenance.
    pub(crate) fn plan_checked<C>(
        self,
        check: impl FnOnce(&AskState) -> Result<C, AskError>,
        edit: impl FnOnce(&mut AskState, C) -> Result<Value, AskError>,
    ) -> Result<ControlAttempt, AskError> {
        let Some(prepared) = self.prepared else {
            let context = self.store.inspect(check).map_err(unavailable)??;
            let result = self
                .store
                .with_records(self.records, |s| edit(s, context))
                .map_err(unavailable)?;
            return Ok(ControlAttempt::completed(result));
        };
        prepared.timing.stage(Stage::LockWait);
        let (lock, owner_turn, position) = match prepared.turn {
            Some(Turn::File(lock, position, state)) => {
                prepared.reclaim.before = Some(state);
                (lock, None, position)
            }
            turn => {
                let wait = admission_metrics::Phase::AskWriteWait.start();
                let lock = diagnostics::LockGuard::try_acquire_exclusive(
                    prepared.file,
                    diagnostics::Operation::Write,
                )
                .context("ask store lock")
                .map_err(unavailable)?;
                drop(wait);
                let Some(lock) = lock else {
                    Reason::AskWriteBusy.count();
                    return Ok(ControlAttempt(Err(Wait::File)));
                };
                let owner_turn = match turn {
                    Some(Turn::Owner(lease)) => Some(lease),
                    None => None,
                    _ => unreachable!(),
                };
                (lock, owner_turn, prepared.position)
            }
        };
        let timed = match crate::platform::lock_accounting::runtime::Immediate::begin(
            prepared.db,
            "asks_immediate",
        ) {
            Ok(tx) => TimedTransaction {
                tx,
                _control: Some(admission_metrics::Phase::AskControlTransaction.start()),
                _all: admission_metrics::Phase::AskWriteTransaction.start(),
            },
            Err(error)
                if matches!(
                    error.sqlite_error_code(),
                    Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
                ) =>
            {
                Reason::SqliteBusy.count();
                return Ok(ControlAttempt(Err(Wait::Hot(error))));
            }
            Err(error) => return Err(unavailable(error.into())),
        };
        prepared.timing.stage(Stage::StoreRead);
        let tx = &timed.tx;
        let Some(current) = ask_changes::verified_position(tx).map_err(unavailable)? else {
            return Ok(ControlAttempt(Err(Wait::Refresh)));
        };
        if current != position {
            Reason::PositionChanged.count();
            if cold_seed(tx, self.records).map_err(unavailable)? {
                return Ok(ControlAttempt(Err(Wait::Refresh)));
            }
            let Some(delta) =
                ask_changes::control_delta_pinned(tx, &position, &current).map_err(unavailable)?
            else {
                return Ok(ControlAttempt(Err(Wait::Refresh)));
            };
            // These rows already committed in another writer. Publish their
            // admission wakes even when our own draft is later discarded.
            let base = prepared.reclaim.before.take().expect("prepared state");
            let (state, _) = AskStore::decode_snapshot(
                self.store.database_path(),
                Some((base, Some(position))),
                delta,
            )
            .map_err(unavailable)?;
            prepared.reclaim.before = Some(state);
        }
        let context = check(prepared.reclaim.before.as_deref().expect("prepared state"))?;
        let outcome = self
            .store
            .apply_draft(
                prepared.reclaim,
                current.generation,
                || Ok(Some(CommitWriter::Pinned(timed, prepared.queue, owner_turn))),
                prepared.ledger,
                prepared.timing,
                |state| edit(state, context),
            )
            .map_err(unavailable)?;
        drop(lock);
        match outcome {
            Ok(result) => Ok(ControlAttempt::completed(result)),
            Err(super::DraftWait::Owner(busy)) => Ok(ControlAttempt(Err(Wait::Owner(busy)))),
            Err(super::DraftWait::Management) => unreachable!("control transaction already pinned"),
        }
    }
}

impl AskStore {
    /// Only control operations which can be recomputed from a fresh authority
    /// snapshot and an unpublished draft belong here. The outermost caller
    /// owns retries. Never release somebody else's authority or session lane.
    pub(crate) fn with_control_authority(
        &self,
        records: &[&str],
        run: impl Fn(&AgentManagementSnapshot, ControlWriter<'_>) -> Result<ControlAttempt, AskError>,
    ) -> Result<Value, AskError> {
        self.control_attempts(records, true, run)
    }

    /// Agent routing also resolves session names under authority. Those
    /// reads must never be made with the Ask file or owner writer held.
    pub(in crate::asks) fn with_routing_authority(
        &self,
        records: &[&str],
        run: impl Fn(&AgentManagementSnapshot, ControlWriter<'_>) -> Result<ControlAttempt, AskError>,
    ) -> Result<Value, AskError> {
        self.control_attempts(records, false, run)
    }

    fn control_attempts(
        &self,
        records: &[&str],
        retain_turn: bool,
        run: impl Fn(&AgentManagementSnapshot, ControlWriter<'_>) -> Result<ControlAttempt, AskError>,
    ) -> Result<Value, AskError> {
        // Publish only the winning attempt, after dropping authority.
        let publish = |(value, hints): (Value, AfterCommit)| {
            hints.publish(self);
            value
        };
        let ordinary = || {
            with_authority(|snapshot| {
                let attempt = run(
                    snapshot,
                    ControlWriter {
                        store: self,
                        records,
                        prepared: None,
                    },
                )?;
                attempt
                    .0
                    .unwrap_or_else(|_| unreachable!("ordinary writer blocks"))
            })
            .map(publish)
        };
        if crate::platform::lock_accounting::thread_holds_file_lock()
            || crate::asks::pause_admission::worker_fence_held()
            || admission_metrics::under_authority()
            || crate::management::v2::session_coordination::thread_holds_lane()
        {
            return ordinary();
        }
        let database = self.database_path();
        let mut remaining = BUSY_TIMEOUT;
        let mut owner_remaining = BUSY_TIMEOUT;
        let mut resources = None;
        let mut queue: Option<UserInputRepository> = None;
        const ESCALATE: usize = 4;
        const MAX_CONFLICTS: usize = 8;
        let mut conflicts = 0;
        let mut priority = None;
        let mut trace: Option<Trace> = None;
        loop {
            if let Some(timing) = &mut trace {
                timing.stage(Stage::ContextRead);
            }
            // Select the hot state and check for any connected archive seed
            // in one WAL snapshot. Promotion and migration must still run
            // under the ordinary lock, including missing or unverified stores.
            let load = |db: &Connection, position: ask_changes::Position| {
                if cold_seed(db, records)? {
                    return Ok(None);
                }
                let before = Self::lookup_hot_snapshot(
                    db,
                    &database,
                    position.clone(),
                    Self::hot_cache_entry(&database),
                    SnapshotRead::WithArchive,
                )?;
                Ok(Some((position, before)))
            };
            let warm = if records.is_empty() {
                ask_changes::with_read_snapshot(&database, load)
            } else {
                ask_changes::with_lookup_snapshot(&database, load)
            }
            .map_err(unavailable)?
            .flatten();
            let Some((position, before)) = warm else {
                if let Some(timing) = &mut trace {
                    // The store became cold or unverified after we entered
                    // the hot writer. Do not reset either busy budget.
                    timing.status(503);
                    return Err(preparation_busy());
                }
                return ordinary();
            };
            let timing = trace.get_or_insert_with(|| {
                let mut t = Trace::new(Path::AsksStoreWrite);
                t.status(500);
                t.stage(Stage::ContextRead);
                t
            });
            if resources.is_none() {
                std::fs::create_dir_all(self.dir())
                    .context("prepare ask store")
                    .map_err(unavailable)?;
                let db = hot_store::prepare_ask_writer(&database, true).map_err(probe_error)?;
                resources = Some((db, crate::management::v2::input_ledger::enabled()));
            }
            let (db, ledger) = resources.as_mut().expect("prepared control writer");
            let file = self.lock_file().map_err(unavailable)?;
            let mut reclaim = WriteReclaim::default();
            reclaim.before = Some(before.clone());
            #[cfg(test)]
            super::reader_safety_tests::before_writer_lock();
            let attempt = with_queued_authority(
                || {
                    let Some(priority) = priority else {
                        return Ok(None);
                    };
                    #[cfg(test)]
                    super::reader_safety_tests::before_control_fallback();
                    match priority {
                        Priority::File => {
                            self.queue_file_turn(records, &position, &before).map(Some)
                        }
                        Priority::Owner => Ok(Some(Turn::Owner(
                            queue
                                .as_ref()
                                .expect("opened owner writer")
                                .queue_ask_turn(),
                        ))),
                    }
                },
                |snapshot, turn| {
                    run(
                        snapshot,
                        ControlWriter {
                            store: self,
                            records,
                            prepared: Some(Prepared {
                                turn,
                                file,
                                db,
                                queue: queue.as_ref(),
                                position: position.clone(),
                                reclaim: &mut reclaim,
                                timing: &mut *timing,
                                ledger: *ledger,
                            }),
                        },
                    )
                },
            )?
            .unwrap_or(ControlAttempt(Err(Wait::Authority)));
            drop(reclaim);
            let wait = match attempt.0 {
                Ok(result) => {
                    timing.status(200);
                    return result.map(publish);
                }
                Err(Wait::Owner(AskSyncWait::Open)) => {
                    queue = Some(self.queue_repository().map_err(unavailable)?);
                    continue;
                }
                Err(wait) => wait,
            };
            #[cfg(test)]
            super::reader_safety_tests::before_writer_retry();
            timing.stage(Stage::LockWait);
            // Open is a one-time prerequisite. All real conflicts, including
            // alternating file / epoch / local / SQLite, share this limit.
            match &wait {
                Wait::Owner(AskSyncWait::Writer(WriteBusy::LocalWriter)) => {
                    Reason::WriterBusy.count()
                }
                Wait::Owner(AskSyncWait::Writer(WriteBusy::Sqlite)) => Reason::SqliteBusy.count(),
                _ => {}
            }
            conflicts += 1;
            if conflicts >= MAX_CONFLICTS {
                timing.status(503);
                return Err(preparation_busy());
            }
            priority = if retain_turn && conflicts >= ESCALATE {
                match &wait {
                    Wait::File | Wait::Refresh => Some(Priority::File),
                    Wait::Owner(AskSyncWait::Writer(WriteBusy::LocalWriter)) => {
                        Some(Priority::Owner)
                    }
                    _ => None,
                }
            } else {
                None
            };
            if priority.is_some() {
                continue;
            }
            match wait {
                Wait::File => {
                    drop(
                        diagnostics::LockGuard::acquire(
                            self.lock_file().map_err(unavailable)?,
                            diagnostics::Operation::Write,
                            diagnostics::Mode::Exclusive,
                        )
                        .context("ask store lock")
                        .map_err(unavailable)?,
                    );
                }
                Wait::Hot(error) => {
                    if remaining.is_zero() {
                        return Err(probe_error(error.into()));
                    }
                    db.busy_timeout(remaining)
                        .context("ask busy timeout")
                        .map_err(unavailable)?;
                    let start = Instant::now();
                    hot_store::probe_ask_writer(db)
                        .context("ask writer")
                        .map_err(probe_error)?;
                    remaining = remaining.saturating_sub(start.elapsed());
                    db.busy_timeout(std::time::Duration::ZERO)
                        .context("reset ask timeout")
                        .map_err(unavailable)?;
                }
                // The retained turn was already dropped. Queue for
                // authority without a turn on the next normal attempt.
                Wait::Authority | Wait::Refresh => {}
                Wait::Owner(AskSyncWait::Open) => unreachable!("handled above"),
                Wait::Owner(AskSyncWait::Writer(WriteBusy::Sqlite))
                    if owner_remaining.is_zero()
                        && crate::management::v2::delegations::control_queue::dispatching() =>
                {
                    return Err(preparation_busy())
                }
                Wait::Owner(AskSyncWait::Writer(busy)) => queue
                    .as_ref()
                    .expect("opened before BEGIN")
                    .wait_for_ask_writer(busy, &mut owner_remaining)
                    .map_err(probe_error)?,
            }
        }
    }

    /// A large suffix or epoch replacement needs a full verified refresh.
    /// Do that before trying authority, with the Ask file pinned. No cache
    /// refresh rendezvous or busy timeout is allowed with the file held.
    fn queue_file_turn<'a>(
        &self,
        records: &[&str],
        previous: &ask_changes::Position,
        base: &Arc<AskState>,
    ) -> Result<Turn<'a>, AskError> {
        use rusqlite::OpenFlags;
        let database = self.database_path();
        let mut db = Connection::open_with_flags(
            &database,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .context("prepare AskStore refresh")
        .map_err(unavailable)?;
        db.busy_timeout(std::time::Duration::ZERO)
            .context("reset AskStore read timeout")
            .map_err(unavailable)?;
        let lock = diagnostics::LockGuard::acquire(
            self.lock_file().map_err(unavailable)?,
            diagnostics::Operation::Write,
            diagnostics::Mode::Exclusive,
        )
        .context("ask store lock")
        .map_err(unavailable)?;
        #[cfg(test)]
        super::reader_safety_tests::after_control_file_turn();
        let refresh = || -> anyhow::Result<_> {
            let tx = crate::platform::lock_accounting::runtime::Deferred::begin(
                &mut db,
                "asks_deferred",
            )?;
            let Some(position) = ask_changes::verified_position(&tx)? else {
                return Ok(None);
            };
            if cold_seed(&tx, records)? {
                return Ok(None);
            }
            let state = if &position == previous {
                base.clone()
            } else {
                let delta = ask_changes::read_pinned(&tx, position.clone(), Some(previous))?;
                Self::decode_snapshot(
                    database,
                    Some((base.clone(), Some(previous.clone()))),
                    delta,
                )?
                .0
            };
            Ok(Some(Turn::File(lock, position, state)))
        };
        refresh()
            .map_err(|error| {
                if ask_changes::PauseReader::busy(&error) {
                    preparation_busy()
                } else {
                    unavailable(error)
                }
            })?
            .ok_or_else(preparation_busy)
    }
}

// Match the first lookup of archive::connected_rows. An empty frontier
// proves there is nothing to promote, even on hosts with a fixed cutoff.
fn cold_seed(db: &Connection, records: &[&str]) -> anyhow::Result<bool> {
    if !records.is_empty() && crate::asks::archive::persisted_cutoff_in(db)?.is_some() {
        for id in records {
            if db.query_row(
                "SELECT EXISTS(SELECT 1 FROM asks_archive_rows WHERE row_key=?1 OR ask_group=?1)",
                [id],
                |row| row.get::<_, bool>(0),
            )? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

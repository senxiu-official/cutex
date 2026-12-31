//! Row-level session store writes (session store Phase 2b,
//! `docs/research/session-store-sqlite.md` in cutex-desktop).
//!
//! [`with_locked_session_store`](super::with_locked_session_store) hands its
//! closure an owned copy of the whole store and commits by comparing every
//! session and receipt with the stored revision: 40-130 ms per update at
//! large-host size, almost all of it copying and comparing launch receipts.
//! [`with_locked_session_rows`] keeps the same fence (the store file lock,
//! then a `BEGIN IMMEDIATE` compare-and-swap on the store revision) but the
//! closure reads the shared snapshot and only the rows it touches are
//! copied, compared and written. Receipts written with a session change are
//! committed in the same transaction.

use std::path::Path;
use std::sync::Arc;

use anyhow::Context;
use crate::platform::lock_accounting::{FileGuard, Lock};

use super::sqlite;
use super::sqlite::ReceiptMap;
use super::sqlite::TouchedRows;
use crate::session::model::CutexSessionRecord;
use crate::session::model::CutexSessionStore;

pub(crate) use super::sqlite::AgentArchive as AgentArchiveReceipts;
pub(crate) use super::sqlite::ExplicitLaunch as ExplicitLaunchReceipts;
pub(crate) use super::sqlite::FormalName as FormalNameReceipts;
pub(crate) use super::sqlite::HumanAdoption as HumanAdoptionReceipts;
pub(crate) use super::sqlite::LaunchTombstone as ExplicitLaunchTombstones;
pub(crate) use super::sqlite::NativeStop as NativeStopReceipts;
pub(crate) use super::sqlite::PaSelfEffect as PaSelfEffectReceipts;
pub(crate) use super::sqlite::QuickChatPromotion as QuickChatPromotionReceipts;

/// The store as seen by one row-level writer: the committed snapshot at
/// [`SessionRows::revision`] plus the rows this writer changed since its last
/// [`SessionRows::commit`].
pub struct SessionRows<'a> {
    path: &'a Path,
    revision: u64,
    /// Always `Some` outside `commit` (taken so the cache can be patched
    /// without copying the store).
    base: Option<Arc<CutexSessionStore>>,
    touched: TouchedRows,
}

impl<'a> SessionRows<'a> {
    fn base(&self) -> &CutexSessionStore {
        self.base.as_deref().expect("session row snapshot")
    }

    /// The store revision the snapshot (and the next commit's
    /// compare-and-swap) is at.
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// A narrow typed repair can change known fields without reserializing
    /// unrelated/default/forward-compatible JSON fields in the stored row.
    pub(crate) fn preserve_unmodified_json(&mut self, key: &str) {
        self.touched.preserve_json.insert(key.to_owned());
    }

    /// The committed store at [`Self::revision`], without this writer's
    /// uncommitted changes. For whole-store validation and receipt reads.
    pub fn committed(&self) -> &CutexSessionStore {
        self.base()
    }

    /// One session (with this writer's uncommitted change, if any).
    pub fn session(&self, key: &str) -> Option<&CutexSessionRecord> {
        if self.touched.sessions.contains(key) {
            self.touched.values.sessions.get(key)
        } else {
            self.base().sessions.get(key)
        }
    }

    /// Every session (with this writer's uncommitted changes), unordered.
    pub fn sessions(&self) -> impl Iterator<Item = (&String, &CutexSessionRecord)> {
        let touched = &self.touched.sessions;
        self.base()
            .sessions
            .iter()
            .filter(move |(key, _)| !touched.contains(key.as_str()))
            .chain(self.touched.values.sessions.iter())
    }

    /// A writable copy of one session row; the change is written by the next
    /// [`Self::commit`] (only if the row then differs from the stored one).
    pub fn session_mut(&mut self, key: &str) -> Option<&mut CutexSessionRecord> {
        if !self.touched.sessions.contains(key) {
            let record = self.base().sessions.get(key)?.clone();
            self.touched.sessions.insert(key.to_string());
            self.touched.values.sessions.insert(key.to_string(), record);
        }
        self.touched.values.sessions.get_mut(key)
    }

    pub fn insert_session(&mut self, key: impl Into<String>, record: CutexSessionRecord) {
        let key = key.into();
        self.touched.sessions.insert(key.clone());
        self.touched.values.sessions.insert(key, record);
    }

    pub fn remove_session(&mut self, key: &str) -> Option<CutexSessionRecord> {
        let previous = self.session(key).cloned();
        self.touched.sessions.insert(key.to_string());
        self.touched.values.sessions.remove(key);
        previous
    }

    /// One receipt (with this writer's uncommitted change, if any).
    #[allow(dead_code)] // API completeness; tests use it.
    pub(crate) fn receipt<M: ReceiptMap>(&self, key: &str) -> Option<&M::Value> {
        if self.touched.receipts.contains(&(M::NAME, key.to_string())) {
            M::map(&self.touched.values).get(key)
        } else {
            M::map(self.base()).get(key)
        }
    }

    /// Writes one receipt row with the next commit (same transaction as the
    /// session rows of that commit).
    pub(crate) fn insert_receipt<M: ReceiptMap>(&mut self, key: impl Into<String>, value: M::Value,
    ) {
        let key = key.into();
        self.touched.receipts.insert((M::NAME, key.clone()));
        M::map_mut(&mut self.touched.values).insert(key, value);
    }

    pub(crate) fn operation_fact(&mut self, fact: crate::agent_bus::operation_notices::Fact) {
        self.touched.operation_facts.push(fact);
    }

    #[allow(dead_code)] // API completeness; tests use it.
    pub(crate) fn remove_receipt<M: ReceiptMap>(&mut self, key: &str) {
        self.touched.receipts.insert((M::NAME, key.to_string()));
        M::map_mut(&mut self.touched.values).remove(key);
    }

    /// The sessions only (with uncommitted changes), as an owned store with
    /// empty receipt maps, for reconciliation code written against a whole
    /// `CutexSessionStore`. Copies every session record (≈1.4 KB each), never
    /// the receipts. Hand the result back with [`Self::replace_sessions`].
    pub fn sessions_copy(&self) -> CutexSessionStore {
        let store = CutexSessionStore {
            sessions: self
                .sessions()
                .map(|(key, record)| (key.clone(), record.clone()))
                .collect(),
            ..CutexSessionStore::default()
        };
        store.store_revision.set(self.revision);
        store
    }

    /// Takes over the sessions of `store` (from [`Self::sessions_copy`]):
    /// records that differ from the current view become touched rows,
    /// missing ones are deleted. Receipts cannot be changed this way.
    pub fn replace_sessions(&mut self, store: &CutexSessionStore) -> anyhow::Result<()> {
        anyhow::ensure!(
            store.quick_chat_promotion_receipts.is_empty() && store.native_stop_receipts.is_empty()
                && store.explicit_launch_receipts.is_empty()
                && store.human_adoption_receipts.is_empty()
                && store.agent_archive_receipts.is_empty()
                && store.formal_name_receipts.is_empty()
                && store.pa_self_effect_receipts.is_empty()
                && store.explicit_launch_tombstones.is_empty(),
            "a sessions-only copy cannot carry receipts; use insert_receipt"
        );
        let removed = self
            .sessions()
            .filter(|(key, _)| !store.sessions.contains_key(key.as_str()))
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in removed {
            self.remove_session(&key);
        }
        for (key, record) in &store.sessions {
            if self.session(key) != Some(record) {
                self.insert_session(key.clone(), record.clone());
            }
        }
        Ok(())
    }

    /// True when this writer has uncommitted changes.
    pub fn is_dirty(&self) -> bool {
        !self.touched.is_empty()
    }

    /// Commits the touched rows if the store is still at [`Self::revision`]
    /// (otherwise [`super::CutexSessionStoreRevisionConflict`]; the store
    /// lock makes that impossible between cutex writers). Rows equal to the
    /// stored ones are skipped and a commit that changes nothing writes
    /// nothing and keeps the revision. Afterwards the view is at the new
    /// revision with no uncommitted changes. Returns the store revision.
    #[track_caller]
    pub fn commit(&mut self) -> anyhow::Result<u64> {
        commit_at(self, std::panic::Location::caller())
    }
}

/// Runs `operation` under the store file lock with a row-level view of the
/// store at its latest revision. Same lock (and lock order: file lock, then
/// the SQLite write lock inside [`SessionRows::commit`]) as
/// [`super::with_locked_session_store`], so row-level and whole-store
/// writers serialise with each other across processes. `operation` runs
/// outside any database transaction; changes not committed when it returns
/// are discarded.
#[track_caller]
pub fn with_locked_session_rows<T>(
    path: &Path,
    operation: impl FnOnce(&mut SessionRows<'_>) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let parent = path.parent().context("session store has no parent")?;
    std::fs::create_dir_all(parent)?;
    sqlite::ensure_ready(path, true, false)?;
    let lock = super::open_store_lock(&parent.join(super::CUTEX_SESSIONS_LOCK_FILE))?;
    let _lock = FileGuard::acquire(lock, Lock::SessionStore).context("Failed to lock cutex session store")?;
    let base = sqlite::shared(path)?;
    let mut rows = SessionRows {
        path,
        revision: base.store_revision.get(),
        base: Some(base),
        touched: TouchedRows::default(),
    };
    operation(&mut rows)
}

/// An import can warm its row snapshot before taking authority. The fence
/// then uses a prepared revision reader and never waits for the session lock.
pub(crate) struct PreparedSessionRows<'a> {
    path: &'a Path,
    file_lock: std::fs::File,
    reader: sqlite::SessionRevisionProbe,
    base: Arc<CutexSessionStore>,
}

pub(crate) enum PreparedSessionAccess<T> {
    Current(T),
    WriterBusy,
    RevisionChanged,
}

impl<'a> PreparedSessionRows<'a> {
    pub(crate) fn read(path: &'a Path) -> anyhow::Result<Self> {
        let parent = path.parent().context("session store has no parent")?;
        std::fs::create_dir_all(parent)?;
        sqlite::ensure_ready(path, true, false)?;
        let file_lock = super::open_store_lock(&parent.join(super::CUTEX_SESSIONS_LOCK_FILE))?;
        let base = sqlite::shared(path)?;
        let reader = sqlite::SessionRevisionProbe::open(path)?;
        Ok(Self { path, file_lock, reader, base })
    }

    pub(crate) fn snapshot(&self) -> &CutexSessionStore {
        &self.base
    }

    #[track_caller]
    pub(crate) fn try_with_current<T>(
        self, operation: impl FnOnce(&mut SessionRows<'_>) -> anyhow::Result<T>,
    ) -> anyhow::Result<PreparedSessionAccess<T>> {
        use PreparedSessionAccess::{Current, RevisionChanged, WriterBusy};
        let Some(_lock) = FileGuard::try_acquire(self.file_lock, Lock::SessionStore)? else { return Ok(WriterBusy) };
        let expected = self.base.store_revision.get();
        match self.reader.read() {
            Ok(current) if current == expected => {}
            Ok(_) => return Ok(RevisionChanged),
            Err(error) if crate::store::sqlite_contention::describe(&error).is_some() => return Ok(WriterBusy),
            Err(error) => return Err(error),
        }
        let mut rows = SessionRows { path: self.path, revision: expected, base: Some(self.base), touched: TouchedRows::default() };
        operation(&mut rows).map(Current)
    }

}

/// One session read straight from the database by store key, or else by
/// `cutex_session_id` (no snapshot load: a short-lived process that needs
/// one record does not parse the whole store). Returns `(key, record)`.
pub fn load_session_row(
    path: &Path,
    key_or_id: &str,
) -> anyhow::Result<Option<(String, CutexSessionRecord)>> {
    sqlite::read_session_row(path, key_or_id)
}

/// Updates one existing session row under the store lock; `None` when the
/// row does not exist. The row is written only if `update` changed it.
#[track_caller]
pub fn update_session_row<T>(
    path: &Path,
    key: &str,
    update: impl FnOnce(&mut CutexSessionRecord) -> anyhow::Result<T>,
) -> anyhow::Result<Option<T>> {
    let started = std::time::Instant::now();
    let result = sqlite::indexed::mutate_at(path, key, |row| {
        let Some(record) = row.as_mut() else {
            return Ok(None);
        };
        let value = update(record)?;
        Ok(Some(value))
    })
    .map(|(result, _)| result);
    if result.is_ok() { sqlite::trace_commit("session row", std::panic::Location::caller(), started); }
    result
}

/// Compare-and-swap of one session row: writes `new` (or deletes the row
/// for `None`) only if the stored row still equals `expected` (`None`: the
/// row must not exist). Fails with [`SessionRowConflict`] otherwise.
#[track_caller]
pub fn compare_and_swap_session_row(
    path: &Path,
    key: &str,
    expected: Option<&CutexSessionRecord>,
    new: Option<CutexSessionRecord>,
) -> anyhow::Result<u64> {
    let started = std::time::Instant::now();
    let result = sqlite::indexed::mutate_at(path, key, |row| {
        if row.as_ref() != expected {
            return Err(SessionRowConflict {
                key: key.to_string(),
            }
            .into());
        }
        *row = new;
        Ok(())
    })
    .map(|(_, revision)| revision);
    if result.is_ok() { sqlite::trace_commit("session CAS", std::panic::Location::caller(), started); }
    result
}

/// Writes (or with `None` removes) one receipt row under the store lock.
#[track_caller]
pub(crate) fn update_receipt_row<M: ReceiptMap>(
    path: &Path,
    key: &str,
    value: Option<M::Value>,
) -> anyhow::Result<u64> {
    let started = std::time::Instant::now();
    let result = sqlite::indexed::put_receipt_at::<M>(path, key, value);
    if result.is_ok() { sqlite::trace_commit("receipt row", std::panic::Location::caller(), started); }
    result
}

/// The metadata patch has already passed its field fences. Recheck the entire
/// target under the writer fence so intervening edits to it retry validation,
/// while unrelated session and receipt writers need no retry.
#[track_caller]
pub(in crate::session) fn save_metadata_row(
    path: &Path,
    store: &CutexSessionStore,
    key: &str,
    before: &CutexSessionRecord,
    member: Option<(&str, Option<String>)>,
) -> anyhow::Result<()> {
    let after = store.sessions.get(key).context("metadata session missing")?;
    let site = std::panic::Location::caller();
    with_locked_session_rows(path, |rows| {
        if rows.session(key) != Some(before) {
            return Err(super::CutexSessionStoreRevisionConflict {
                expected: store.store_revision.get(),
                actual: rows.revision(),
            }.into());
        }
        rows.insert_session(key, after.clone());
        rows.preserve_unmodified_json(key);
        // The caller's snapshot may predate other committed rows. Do not
        // advance its whole-store CAS token after rebasing just this edit.
        sqlite::commit_rows_locked(
            path, rows.revision, &mut rows.base, &rows.touched, site, member,
        )?;
        Ok(())
    })
}

fn commit_at(rows: &mut SessionRows<'_>, site: sqlite::Site) -> anyhow::Result<u64> {
    if rows.touched.is_empty() {
        return Ok(rows.revision);
    }
    let next = sqlite::commit_rows_locked(rows.path, rows.revision, &mut rows.base, &rows.touched, site, None,
    )?;
    rows.revision = next;
    rows.touched = TouchedRows::default();
    Ok(next)
}

/// [`compare_and_swap_session_row`] found the row changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionRowConflict {
    pub key: String,
}

impl std::fmt::Display for SessionRowConflict {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "cutex session {} changed concurrently; reload before retrying",
            self.key
        )
    }
}

impl std::error::Error for SessionRowConflict {}

#[cfg(test)]
mod tests;

//! SQLite transaction lifetimes for the shared lock recorder.

use crate::platform::lock_accounting::runtime::{Timer, Wait};

/// Measure the read snapshot until SQLite releases it. A separate
/// guard keeps a read-only connection from ever reserving a writer.
pub(crate) struct Deferred<'a> {
    tx: rusqlite::Transaction<'a>,
    _timer: Timer,
}

impl<'a> Deferred<'a> {
    #[track_caller]
    pub(crate) fn begin(
        db: &'a mut rusqlite::Connection,
        label: &'static str,
    ) -> rusqlite::Result<Self> {
        let wait = Wait::start();
        let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Deferred)?;
        Ok(Self {
            tx,
            _timer: wait.acquired(label, "transaction"),
        })
    }

    pub(crate) fn commit(self) -> rusqlite::Result<()> {
        self.tx.commit()
    }
}

impl<'a> std::ops::Deref for Deferred<'a> {
    type Target = rusqlite::Transaction<'a>;
    fn deref(&self) -> &Self::Target {
        &self.tx
    }
}

/// SQL boundary only. Neither BEGIN latency nor this timer is a VFS lock.
pub(crate) struct Immediate<'a> {
    tx: rusqlite::Transaction<'a>,
    _timer: Timer,
}
impl<'a> Immediate<'a> {
    #[track_caller]
    pub(crate) fn begin(
        db: &'a mut rusqlite::Connection,
        label: &'static str,
    ) -> rusqlite::Result<Self> {
        let wait = Wait::start();
        let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        Ok(Self {
            tx,
            _timer: wait.acquired(label, "transaction"),
        })
    }
    pub(crate) fn commit(self) -> rusqlite::Result<()> {
        self.tx.commit()
    }
    pub(crate) fn rollback(self) -> rusqlite::Result<()> {
        self.tx.rollback()
    }
}
impl<'a> std::ops::Deref for Immediate<'a> {
    type Target = rusqlite::Transaction<'a>;
    fn deref(&self) -> &Self::Target {
        &self.tx
    }
}

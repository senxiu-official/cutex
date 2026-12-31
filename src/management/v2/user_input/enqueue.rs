//! Serialize the durable queue commit with numbered ask changes without
//! queueing for the owner writer under AskStore's shared file lock.
use super::*;
use crate::asks::store::AskState;
use crate::store::{db::BUSY_TIMEOUT, spec};

#[cfg(test)]
thread_local! {
    pub(super) static AFTER_PLAN: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
    pub(super) static ON_BUSY: std::cell::Cell<Option<std::sync::mpsc::Sender<crate::store::db::WriteBusy>>> = const { std::cell::Cell::new(None) };
}

impl UserInputRepository {
    /// Only the in-memory plan can repeat. In particular, native delivery,
    /// image reads, provenance callbacks and start/stop effects stay outside.
    pub(super) fn enqueue_prepared(
        &self,
        session: &str,
        message: &str,
        plan: impl Fn(&mut SessionInputState, &AskState) -> anyhow::Result<QueueEnqueueDecision>,
    ) -> anyhow::Result<QueueEnqueueDecision> {
        let asks = self.ask_store();
        let mut remaining = BUSY_TIMEOUT;
        // A busy probe is not a reservation. Bound repeated losses to
        // other writers as well as stale plans without a blocking fallback.
        const MAX_ATTEMPTS: usize = 64;
        for attempt in 0..MAX_ATTEMPTS {
            let snapshot = asks.enqueue_snapshot()?;
            let ((before, revision, expiry), epoch) = self.db.read(|tx| {
                Ok((
                    sql::selected_for_enqueue(tx.sql(), session, message)?,
                    tx.head(spec("user-input"))?.epoch,
                ))
            })?;
            let mut after = before.clone().unwrap_or_default();
            let planned = plan(&mut after, &snapshot.0);
            #[cfg(test)]
            if let Some(hook) = AFTER_PLAN.take() {
                hook();
            }
            let result = asks.commit_enqueue(session, &snapshot, || {
                self.db.try_begin_write(|tx| {
                    if tx.head(spec("user-input"))?.epoch != epoch
                        || sql::revision(tx.sql(), session)? != revision
                    {
                        return Ok(None);
                    }
                    let decision = planned?;
                    let pruned = expiry.apply(tx)?;
                    let current = if pruned.iter().any(|id| id == session) {
                        sql::revision(tx.sql(), session)?
                    } else {
                        revision
                    };
                    let changed = sql::apply(tx, session, current, before.as_ref(), Some(&after))?;
                    Ok(Some((decision, changed, pruned)))
                })
            })?;
            match result {
                Some(Ok(Some((decision, changed, pruned)))) => {
                    for id in pruned {
                        super::super::admission::changed(&id);
                    }
                    if changed {
                        super::super::admission::changed(session);
                    }
                    return Ok(decision);
                }
                Some(Err(busy)) => {
                    #[cfg(test)]
                    if let Some(sender) = ON_BUSY.take() {
                        sender.send(busy).unwrap();
                    }
                    if super::super::control_timing::admission::under_authority() {
                        return Err(crate::asks::pause_admission::Deferred.into());
                    }
                    if attempt + 1 < MAX_ATTEMPTS {
                        self.db.wait_for_writer(busy, &mut remaining)?;
                    }
                }
                None | Some(Ok(None)) => {}
            }
            super::super::input_disposal::check(session, [message])?;
        }
        Err(crate::asks::pause_admission::Deferred.into())
    }
}

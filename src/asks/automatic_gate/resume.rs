//! A post-commit scheduling hint, never authority to open a runtime.
use super::{receipt, AskStore, Status};
use crate::asks::{
    pause_admission, project_control,
    routing_policy::RoutingContext,
    store::{AskError, AskState},
};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{mpsc, Mutex},
    time::{Duration, Instant},
};

const CAPACITY: usize = 64;
const LIFETIME: Duration = Duration::from_millis(1400);

// The Native set timeout is two seconds. After timeout or process loss a
// normal tick can consume the new stamp. Clock discontinuities fail safe:
// neither a future timestamp nor a stale one can strand the gate.
pub(super) fn in_flight(receipt: &super::Receipt) -> bool {
    receipt
        .reopening_at_ms
        .is_some_and(|ms| (0..2_000).contains(&Utc::now().timestamp_millis().saturating_sub(ms)))
}

pub struct Reopen {
    pub(super) claim: std::sync::OnceLock<(uuid::Uuid, i64)>,
    session: String,
    generation: u64,
    project: String,
    epoch: u64,
    receipt: super::Receipt,
    expires: Instant,
}

impl Reopen {
    pub fn session(&self) -> &str {
        &self.session
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn stamp(&self) -> uuid::Uuid {
        self.receipt.stamp
    }
    pub fn claimed(&self) -> Option<uuid::Uuid> {
        self.claim.get().map(|&(stamp, _)| stamp)
    }

    // Only a positive Native acknowledgement retires this exact marker.
    // A busy or failed write leaves it visible to normal reconciliation.
    pub fn finish(&self, store: &AskStore) -> anyhow::Result<()> {
        let Some(&(claim, started)) = self.claim.get() else {
            return Ok(());
        };
        store.try_edit_gate_receipt(self.session(), |s| {
            if let Some(p) = s.presence.get_mut(self.session()) {
                // A new close may acknowledge the same intent and stamp,
                // but it no longer owns this in-flight open marker.
                if receipt(p).is_some_and(|r| {
                    r.stamp == claim
                        && r.intent == self.receipt.intent
                        && r.status == Status::Pending
                        && r.reopening_at_ms == Some(started)
                }) {
                    p.automatic_gate = None;
                }
            }
        })?;
        Ok(())
    }

    pub fn expired(&self) -> bool {
        Instant::now() >= self.expires
    }

    pub(super) fn matches(&self, state: &AskState) -> bool {
        !self.expired()
            && state
                .project_control
                .projects
                .get(&self.project)
                .is_some_and(|c| c.epoch == self.epoch && c.pause_id.is_none())
            && state.presence.get(&self.session).is_some_and(|p| {
                p.online
                    && p.runtime_generation == Some(self.generation)
                    && receipt(p) == Some(&self.receipt)
            })
    }

    // This probe is selective so unrelated Ask revisions cannot invalidate it.
    // The recipient permit and the authorized edit still have to succeed.
    pub fn current(&self, store: &AskStore) -> anyhow::Result<bool> {
        store
            .try_authorized_gate_controls(&self.session, |state, roster| {
                self.matches(state) && !pause_admission::is_paused_in(state, roster, &self.session)
            })?
            .ok_or_else(|| pause_admission::Deferred.into())
    }
}

static LISTENERS: Mutex<BTreeMap<PathBuf, mpsc::SyncSender<Reopen>>> = Mutex::new(BTreeMap::new());
pub struct Subscription(PathBuf);

impl Drop for Subscription {
    fn drop(&mut self) {
        if let Ok(mut listeners) = LISTENERS.lock() {
            listeners.remove(&self.0);
        }
    }
}

pub fn subscribe(store: &AskStore) -> anyhow::Result<(Subscription, mpsc::Receiver<Reopen>)> {
    let mut listeners = LISTENERS
        .lock()
        .map_err(|_| anyhow::anyhow!("resume listener unavailable"))?;
    let path = store.dir().to_owned();
    anyhow::ensure!(
        !listeners.contains_key(&path),
        "resume listener already installed"
    );
    let (tx, rx) = mpsc::sync_channel(CAPACITY);
    listeners.insert(path.clone(), tx);
    Ok((Subscription(path), rx))
}

// Only operations::execute's mutation closure can populate this list.
// A replay never enters that closure. An unsuccessful commit drops the list.
#[derive(Default)]
pub(crate) struct AfterCommit(Vec<Reopen>);

impl AfterCommit {
    pub(crate) fn apply(
        &mut self,
        s: &mut AskState,
        ctx: &RoutingContext,
        input: &project_control::ResumeRequest,
        host: &str,
        now: DateTime<Utc>,
    ) -> Result<Value, AskError> {
        let result = project_control::resume(s, ctx, input, host, now)?;
        let expires = Instant::now() + LIFETIME;
        for member in result["memberOutcomes"].as_array().into_iter().flatten() {
            if self.0.len() == CAPACITY {
                break;
            }
            let Some(id) = member["sessionId"].as_str() else {
                continue;
            };
            let Some(p) = s
                .presence
                .get(id)
                .filter(|p| p.online && p.agent_pause.is_none())
            else {
                continue;
            };
            let Some(confirmed) = receipt(p).filter(|r| {
                r.status == Status::Confirmed && r.intent.projects.contains(&input.pause_id)
            }) else {
                continue;
            };
            self.0.push(Reopen {
                claim: Default::default(),
                session: id.to_owned(),
                generation: confirmed.intent.generation,
                project: ctx.project_id.clone(),
                epoch: s.project_control.projects[&ctx.project_id].epoch,
                receipt: confirmed.clone(),
                expires,
            });
        }
        Ok(result)
    }

    // Never block a response on gate transport, pool availability or a full
    // queue. A dropped hint leaves the durable receipt for ordinary polling.
    pub(crate) fn publish(self, store: &AskStore) {
        if self.0.is_empty() {
            return;
        }
        let Ok(listeners) = LISTENERS.lock() else {
            return;
        };
        let Some(tx) = listeners.get(store.dir()).cloned() else {
            return;
        };
        drop(listeners);
        let expires = Instant::now() + LIFETIME;
        for mut hint in self.0 {
            hint.expires = expires;
            if tx.try_send(hint).is_err() {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asks::automatic_gate::{Intent, Receipt};
    #[test]
    fn saturated_commit_queue_returns_without_waiting_and_preserves_queued_targets() {
        let (store, _dir) = crate::asks::store::tests::temp_store("full-resume-queue");
        let (_guard, rx) = subscribe(&store).unwrap();
        let hint = |n: usize| Reopen {
            claim: Default::default(),
            project: "p".into(),
            session: format!("cutex.target-{n}"),
            generation: 1,
            epoch: 2,
            receipt: Receipt {
                intent: Intent {
                    generation: 1,
                    individual: None,
                    projects: ["pause".to_string()].into(),
                },
                status: Status::Confirmed,
                stamp: uuid::Uuid::new_v4(),
                reopening_at_ms: None,
            },
            expires: Instant::now(),
        };
        AfterCommit((0..CAPACITY).map(hint).collect()).publish(&store);
        let (done, response) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            AfterCommit(vec![hint(CAPACITY)]).publish(&store);
            done.send(()).unwrap();
        });
        response.recv_timeout(Duration::from_secs(2)).unwrap();
        worker.join().unwrap();
        let queued = rx.try_iter().map(|r| r.session).collect::<Vec<_>>();
        assert_eq!(
            queued,
            (0..CAPACITY).map(|n| hint(n).session).collect::<Vec<_>>()
        );
    }
}

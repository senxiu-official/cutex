//! Private ACP endpoint publication. The session store serializes writers,
//! but neither a store commit nor a lease close may hold the registry lock.
use super::AcpDaemonTransport;
use crate::session::model::CutexAppServerRuntimeBinding as Binding;
use anyhow::{ensure, Context, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};
use uuid::Uuid;

pub(super) struct Registry {
    stopping: AtomicBool,
    entries: Mutex<Entries>,
    settled: Condvar,
}

struct Entries {
    live: BTreeMap<String, AcpDaemonTransport>,
    pending: BTreeMap<String, Pending>,
}

struct Pending {
    generation: Uuid,
    session_id: String,
    pid: u32,
    revoked: bool,
}

// Drop also cancels the reservation on a failed or unwinding store callback.
// The token and pipe stay local to the publisher until the commit succeeds.
struct Publication<'a> {
    registry: &'a Registry,
    endpoint: &'a str,
    generation: Uuid,
    finished: bool,
}

impl Drop for Publication<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Ok(mut entries) = self.registry.lock() {
            if entries.pending.get(self.endpoint).is_some_and(|p| p.generation == self.generation) {
                entries.pending.remove(self.endpoint);
            }
        }
        self.registry.settled.notify_all();
    }
}

impl Registry {
    pub(super) const fn new() -> Self {
        Self {
            stopping: AtomicBool::new(false),
            entries: Mutex::new(Entries {
                live: BTreeMap::new(),
                pending: BTreeMap::new(),
            }),
            settled: Condvar::new(),
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, Entries>> {
        self.entries.lock().map_err(|_| anyhow::anyhow!("ACP daemon transport lock poisoned"))
    }

    // Called from the signal handler. The shutdown worker takes the lock
    // later to observe every registration admitted before this store.
    pub(super) fn begin_shutdown(&self) {
        self.stopping.store(true, Ordering::SeqCst);
    }

    pub(super) fn stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    pub(super) fn register(
        &self,
        endpoint: &str,
        transport: AcpDaemonTransport,
        commit: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let generation = Uuid::new_v4();
        {
            let mut entries = self.lock()?;
            ensure!(!self.stopping(), "acp_daemon_stopping");
            ensure!(!entries.pending.contains_key(endpoint), "ACP endpoint publication in progress");
            entries.pending.insert(
                endpoint.into(),
                Pending {
                    generation,
                    session_id: transport.session_id.clone(),
                    pid: transport.pid,
                    revoked: false,
                },
            );
        }
        let mut publication = Publication {
            registry: self,
            endpoint,
            generation,
            finished: false,
        };
        commit()?;

        // A shutdown after admission must still see this successful commit.
        // Forgetting this exact PID while it commits vetoes publication.
        // The binding may already be durable. DSH stops the adapter on this
        // error, so the stored row alone is not proof of a live transport.
        let replaced = {
            let mut entries = self.lock()?;
            ensure!(
                entries.pending.get(endpoint).is_some_and(|p| p.generation == generation && !p.revoked),
                "ACP endpoint publication revoked"
            );
            entries.pending.remove(endpoint);
            publication.finished = true;
            entries.live.insert(endpoint.into(), transport)
        };
        self.settled.notify_all();
        drop(replaced);
        Ok(())
    }

    pub(super) fn forget(&self, endpoint: &str, pid: u32) {
        let removed = {
            let Ok(mut entries) = self.lock() else { return };
            if let Some(pending) = entries.pending.get_mut(endpoint).filter(|p| p.pid == pid) {
                pending.revoked = true;
            }
            if entries.live.get(endpoint).is_some_and(|entry| entry.pid == pid) {
                entries.live.remove(endpoint)
            } else {
                None
            }
        };
        drop(removed);
    }

    pub(super) fn owns(&self, binding: &Binding) -> bool {
        self.lock().is_ok_and(|entries| {
            entries.live.get(&binding.endpoint).is_some_and(|entry| entry.pid == binding.pid)
        })
    }

    pub(super) fn token(&self, binding: &Binding) -> Result<String> {
        let entries = self.lock()?;
        let entry = entries.live.get(&binding.endpoint)
            .filter(|entry| entry.pid == binding.pid)
            .context("this daemon does not own the current ACP transport")?;
        Ok(entry.token.clone())
    }

    // A durable row can become readable just before its publisher returns.
    // Absence of a published token alone is not evidence of an orphan.
    pub(super) fn require_unclaimed(&self, binding: &Binding) -> Result<()> {
        let entries = self.lock()?;
        ensure!(
            entries.live.get(&binding.endpoint).is_none_or(|entry| entry.pid != binding.pid)
                && entries.pending.get(&binding.endpoint).is_none_or(|p| p.pid != binding.pid),
            "ACP transport is owned or being published"
        );
        Ok(())
    }

    pub(super) fn sessions(&self) -> Result<BTreeSet<String>> {
        Ok(self.lock()?.live.values().map(|entry| entry.session_id.clone()).collect())
    }

    pub(super) fn shutdown_sessions(&self, mut cleanup: impl FnMut(String)) -> Result<()> {
        ensure!(self.stopping(), "ACP transport registration still open");
        let (ready, pending) = {
            let entries = self.lock()?;
            let pending: BTreeSet<_> = entries.pending.values().map(|p| p.session_id.clone()).collect();
            let ready: BTreeSet<_> = entries.live.values()
                .filter(|entry| !pending.contains(&entry.session_id))
                .map(|entry| entry.session_id.clone())
                .collect();
            (ready, pending)
        };
        // No lane or session-store operation runs under the table lock.
        for id in ready {
            cleanup(id);
        }
        if !pending.is_empty() {
            let settled: BTreeSet<_> = {
                let entries = self.settled
                    .wait_while(self.lock()?, |entries| !entries.pending.is_empty())
                    .map_err(|_| anyhow::anyhow!("ACP daemon transport lock poisoned"))?;
                entries.live.values()
                    .filter(|entry| pending.contains(&entry.session_id))
                    .map(|entry| entry.session_id.clone())
                    .collect()
            };
            for id in settled {
                cleanup(id);
            }
        }
        Ok(())
    }
}

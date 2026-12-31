//! Generation-fenced evidence for an explicitly requested runtime stop.
//!
//! Observers in different processes see the same receipt. A pending receipt is
//! valid only while its exact writer process lives. The file lock serializes
//! claim publication. Completion means the stop operation
//! proved the process stopped, never merely that a socket reset occurred.
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context};
use chrono::{DateTime, Utc};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StopState { Closing, Offline, Failed }

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Receipt {
    session: String,
    generation: u64,
    state: StopState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner: Option<Owner>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Owner {
    pid: u32,
    started_at: DateTime<Utc>,
    nonce: uuid::Uuid,
}

impl Owner {
    fn current() -> anyhow::Result<Self> {
        let pid = std::process::id();
        Ok(Self {
            pid,
            started_at: crate::platform::process::process_started_at(pid)?,
            nonce: uuid::Uuid::new_v4(),
        })
    }

    fn is_live(&self) -> anyhow::Result<bool> {
        use crate::platform::process::{process_is_running, process_started_at};
        if !process_is_running(self.pid) {
            return Ok(false);
        }
        match process_started_at(self.pid) {
            Ok(started_at) => Ok(started_at == self.started_at),
            Err(_) if !process_is_running(self.pid) => Ok(false),
            Err(error) => Err(error),
        }
    }
}

fn read_receipt(path: &Path, session: &str) -> anyhow::Result<Option<Receipt>> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let max_bytes = session.len().saturating_mul(6).saturating_add(1024);
    let mut bytes = Vec::new();
    file.take((max_bytes as u64).saturating_add(1)).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= max_bytes, "runtime stop receipt is too large");
    Ok(Some(serde_json::from_slice(&bytes)?))
}

fn publish_receipt(path: &Path, observed: Option<&Receipt>, receipt: &Receipt, wait_for_lock: bool) -> anyhow::Result<()> {
    let prepared = path.with_extension(format!("{}.pending", uuid::Uuid::new_v4()));
    crate::config::atomic::write_private_pretty_json_atomic(&prepared, receipt, "runtime stop")?;
    let published = (|| -> anyhow::Result<()> {
        let lock = OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .open(path.with_extension("lock"))?;
        if wait_for_lock {
            FileExt::lock_exclusive(&lock)?;
        } else {
            lock.try_lock_exclusive().context("runtime stop already in progress")?;
        }
        // Legacy writers retain this same lock until completion.
        ensure!(read_receipt(path, &receipt.session)?.as_ref() == observed, "runtime stop receipt changed");
        fs::rename(&prepared, path).context("publish runtime stop")
    })();
    if published.is_err() {
        let _ = fs::remove_file(prepared);
    }
    published
}

pub(crate) fn path(session: &str, generation: u64) -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join("runtime-stops")
        .join(format!("{:x}-{generation}.json", Sha256::digest(session.as_bytes()))))
}

/// A stop whose original effect already ended. Stage a terminal receipt
/// before retaking authority; never publish Closing or issue a second stop.
/// Dropping a failed CAS discards only this attempt's private temporary file.
pub struct RecoveredStop {
    path: PathBuf,
    prepared: Option<PathBuf>,
    observed: Option<Receipt>,
    session: String,
    lock: File,
}

impl RecoveredStop {
    pub fn prepare(session: &str, generation: u64) -> anyhow::Result<Self> {
        Self::prepare_at(path(session, generation)?, session, generation)
    }

    fn prepare_at(path: PathBuf, session: &str, generation: u64) -> anyhow::Result<Self> {
        ensure!(generation > 0, "runtime stop requires a proven generation");
        crate::profiles::materialize::create_private_dir_all(path.parent().context("stop receipt parent")?)?;
        let observed = read_receipt(&path, session)?;
        if let Some(old) = &observed {
            ensure!(old.session == session && old.generation == generation, "runtime stop occurrence changed");
            if let (StopState::Closing, Some(owner)) = (old.state, &old.owner) {
                ensure!(!owner.is_live()?, "runtime stop already in progress");
            }
        }
        let lock = OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .open(path.with_extension("lock"))?;
        let prepared = if observed.as_ref().is_some_and(|old| old.state == StopState::Offline) {
            None
        } else {
            let temp = path.with_extension(format!("{}.pending", uuid::Uuid::new_v4()));
            let receipt = Receipt { session: session.into(), generation, state: StopState::Offline, owner: None };
            crate::config::atomic::write_private_pretty_json_atomic(&temp, &receipt, "recovered runtime stop")?;
            Some(temp)
        };
        Ok(Self { path, prepared, observed, session: session.into(), lock })
    }

    /// Reserve the receipt before taking either session writer. The same
    /// generation's writers all serialize on this file, including legacy ones.
    pub(crate) fn reserve(self) -> anyhow::Result<ReservedStop> {
        FileExt::try_lock_exclusive(&self.lock).context("runtime stop already in progress")?;
        ensure!(read_receipt(&self.path, &self.session)? == self.observed, "runtime stop receipt changed");
        Ok(ReservedStop(self))
    }

    /// Only after fresh proof of the exact generation's absence.
    pub fn publish_if<G>(self, guard: impl FnOnce() -> anyhow::Result<G>) -> anyhow::Result<()> {
        self.reserve()?.publish_if(guard)
    }
}

/// Retained by the caller until the session writer and Bus have been
/// released, including on a failed CAS, guard acquisition or rename.
pub(crate) struct ReservedStop(RecoveredStop);

impl ReservedStop {
    pub(crate) fn publish_if<G>(&mut self, guard: impl FnOnce() -> anyhow::Result<G>) -> anyhow::Result<()> {
        let _guard = guard()?;
        if let Some(temp) = &self.0.prepared {
            fs::rename(temp, &self.0.path).context("publish recovered runtime stop")?;
            self.0.prepared = None;
        }
        Ok(())
    }
}

impl Drop for RecoveredStop {
    fn drop(&mut self) {
        if let Some(temp) = self.prepared.take() { let _ = fs::remove_file(temp); }
    }
}

pub struct RequestedStop {
    path: PathBuf,
    receipt: Receipt,
    finished: bool,
}

impl RequestedStop {
    pub fn run<T>(session: &str, generation: u64, operation: impl FnOnce() -> anyhow::Result<T>,
        stopped: impl FnOnce(&T) -> bool) -> anyhow::Result<T> {
        // Never-started legacy sessions have no occurrence to classify.
        let guard = (generation > 0).then(|| Self::begin(session, generation)).transpose()?;
        let result = operation()?;
        if let Some(guard) = guard { guard.finish(stopped(&result))?; }
        Ok(result)
    }

    pub fn begin(session: &str, generation: u64) -> anyhow::Result<Self> {
        Self::begin_at(path(session, generation)?, session, generation)
    }

    fn begin_at(path: PathBuf, session: &str, generation: u64) -> anyhow::Result<Self> {
        ensure!(generation > 0, "runtime stop requires a proven generation");
        crate::profiles::materialize::create_private_dir_all(path.parent().context("stop receipt parent")?)?;
        let observed = read_receipt(&path, session)?;
        if let Some(owner) = observed.as_ref()
            .filter(|receipt| receipt.state == StopState::Closing)
            .and_then(|receipt| receipt.owner.as_ref())
        {
            ensure!(!owner.is_live()?, "runtime stop already in progress");
        }
        let receipt = Receipt { session: session.into(), generation, state: StopState::Closing, owner: Some(Owner::current()?) };
        publish_receipt(&path, observed.as_ref(), &receipt, false)?;
        Ok(Self { path, receipt, finished: false })
    }

    pub fn finish(mut self, stopped: bool) -> anyhow::Result<()> {
        self.publish_terminal(if stopped { StopState::Offline } else { StopState::Failed })?;
        self.finished = true;
        Ok(())
    }

    fn publish_terminal(&self, state: StopState) -> anyhow::Result<()> {
        let terminal = Receipt {
            session: self.receipt.session.clone(),
            generation: self.receipt.generation,
            state,
            owner: None,
        };
        publish_receipt(&self.path, Some(&self.receipt), &terminal, true)
    }
}

impl Drop for RequestedStop {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.publish_terminal(StopState::Failed);
        }
    }
}

/// Unlike the read-only projection, automatic recovery needs affirmative
/// evidence that no stop is pending. A corrupt or ambiguous receipt cannot
/// authorize reconnect, even when its writer is no longer available.
pub(crate) fn permits_queue_reconnect(session: &str, generation: u64) -> anyhow::Result<bool> {
    let receipt = read_receipt(&path(session, generation)?, session)?;
    Ok(receipt.is_none_or(|r| r.session == session && r.generation == generation && r.state == StopState::Failed))
}

pub fn state(session: &str, generation: u64) -> Option<StopState> {
    state_at(&path(session, generation).ok()?, session, generation)
}

pub(crate) fn state_at(path: &Path, session: &str, generation: u64) -> Option<StopState> {
    let read = || read_receipt(path, session).ok().flatten().filter(|receipt|
        receipt.session == session && receipt.generation == generation && generation != 0);
    let receipt = read()?;
    if receipt.state != StopState::Closing { return Some(receipt.state); }
    if let Some(owner) = &receipt.owner {
        if owner.is_live().ok()? {
            return Some(StopState::Closing);
        }
    } else {
        // Old receipts used the existence of their writer's OS lock as proof.
        // Do not create a lock file on the observation path.
        let lock = OpenOptions::new().read(true).write(true).open(path.with_extension("lock")).ok()?;
        match lock.try_lock_exclusive() {
            Err(error) if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() =>
                return Some(StopState::Closing),
            Ok(()) => drop(lock),
            _ => return None,
        }
    }
    // A terminal write may have raced the first read and the liveness check.
    let latest = read()?;
    (latest.state != StopState::Closing).then_some(latest.state)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt_path() -> PathBuf {
        std::env::temp_dir().join(format!("stop-{}", uuid::Uuid::new_v4())).join("receipt.json")
    }

    #[test]
    fn recovered_stop_is_nonblocking_and_never_overwrites_a_later_claim() {
        let path = receipt_path();
        let prepare = || RecoveredStop::prepare_at(path.clone(), "agent", 7);
        let first = prepare().unwrap();
        let lock = File::open(path.with_extension("lock")).unwrap();
        FileExt::lock_exclusive(&lock).unwrap();
        assert!(first.publish_if(|| Ok(())).is_err());
        assert_eq!(state_at(&path, "agent", 7), None);
        drop(lock);
        let stale = prepare().unwrap();
        let fresh = RequestedStop::begin_at(path.clone(), "agent", 7).unwrap();
        assert!(prepare().is_err());
        assert!(stale.publish_if(|| Ok(())).is_err());
        assert_eq!(state_at(&path, "agent", 7), Some(StopState::Closing));
        fresh.finish(false).unwrap();
        prepare().unwrap().publish_if(|| Ok(())).unwrap();
        prepare().unwrap().publish_if(|| Ok(())).unwrap();
        assert_eq!(state_at(&path, "agent", 7), Some(StopState::Offline));
    }

    #[test]
    fn requested_stop_is_generation_fenced_and_only_success_becomes_offline() {
        let path = receipt_path();
        let stop = RequestedStop::begin_at(path.clone(), "agent", 7).unwrap();
        assert_eq!(state_at(&path, "agent", 7), Some(StopState::Closing));
        assert_eq!(state_at(&path, "agent", 8), None);
        assert_eq!(state_at(&path, "other", 7), None);
        assert!(RequestedStop::begin_at(path.clone(), "agent", 7).is_err());
        stop.finish(true).unwrap();
        assert_eq!(state_at(&path, "agent", 7), Some(StopState::Offline));
        let stop = RequestedStop::begin_at(path.clone(), "agent", 8).unwrap();
        stop.finish(false).unwrap();
        assert_eq!(state_at(&path, "agent", 8), Some(StopState::Failed));
        assert_eq!(state_at(&path, "agent", 7), None);
    }

    #[test]
    fn failure_or_abandoned_pending_receipt_never_hides_a_crash() {
        let path = receipt_path();
        drop(RequestedStop::begin_at(path.clone(), "agent", 2).unwrap());
        assert_eq!(state_at(&path, "agent", 2), Some(StopState::Failed));
        // Model a process exiting without Drop: the OS releases its file lock.
        let receipt = Receipt { session: "agent".into(), generation: 2, state: StopState::Closing, owner: None };
        crate::config::atomic::write_private_pretty_json_atomic(&path, &receipt, "fixture").unwrap();
        assert_eq!(state_at(&path, "agent", 2), None);
        assert_eq!(state_at(&path, "agent", 0), None);
    }

    #[test]
    fn reused_stop_owner_pid_does_not_keep_a_pending_receipt() {
        let path = receipt_path();
        let old = Receipt {
            session: "agent".into(),
            generation: 9,
            state: StopState::Closing,
            owner: Some(Owner {
                pid: std::process::id(),
                started_at: DateTime::from_timestamp(0, 0).unwrap(),
                nonce: uuid::Uuid::new_v4(),
            }),
        };
        crate::config::atomic::write_private_pretty_json_atomic(&path, &old, "fixture").unwrap();
        assert_eq!(state_at(&path, "agent", 9), None);
        let stop = RequestedStop::begin_at(path.clone(), "agent", 9).unwrap();
        assert_eq!(state_at(&path, "agent", 9), Some(StopState::Closing));
        stop.finish(true).unwrap();
        assert_eq!(state_at(&path, "agent", 9), Some(StopState::Offline));
    }

    #[test]
    fn late_old_generation_cannot_replace_new_pending_or_terminal_receipt() {
        let _home = crate::config::paths::test_home_env_lock();
        let id = format!("cutex.stop-race-{}", uuid::Uuid::new_v4());
        let old = RequestedStop::begin(&id, 7).unwrap();
        let new = RequestedStop::begin(&id, 8).unwrap();
        old.finish(true).unwrap();
        assert_eq!(state(&id, 8), Some(StopState::Closing));
        new.finish(true).unwrap();
        // A stale caller arriving even after the new stop completed is isolated.
        drop(RequestedStop::begin(&id, 7).unwrap());
        assert_eq!(state(&id, 8), Some(StopState::Offline));
        assert_eq!(state(&id, 7), Some(StopState::Failed));
    }

    #[test]
    fn stop_receipt_child_process() {
        let Some(path) = crate::config::env::var_os("CUTEX_STOP_RECEIPT_CHILD") else { return };
        let path = PathBuf::from(path);
        let _stop = RequestedStop::begin_at(path.clone(), "child", 9).unwrap();
        std::fs::write(path.with_extension("ready"), b"ready").unwrap();
        while !path.with_extension("exit").exists() {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        // Actual process death, deliberately bypassing Rust Drop.
        std::process::exit(23);
    }

    #[test]
    fn another_process_observes_pending_only_until_owner_process_dies() {
        let _home = crate::config::paths::test_home_env_lock();
        struct Child(std::process::Child);
        impl Drop for Child {
            fn drop(&mut self) { let _ = self.0.kill(); let _ = self.0.wait(); }
        }
        let path = receipt_path();
        let mut child = Child(std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "session::runtime_stop::tests::stop_receipt_child_process", "--nocapture"])
            .env_remove("TETHYS_UNE_STOP_RECEIPT_CHILD")
            .env("CUTEX_STOP_RECEIPT_CHILD", &path).spawn().unwrap());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !path.with_extension("ready").exists() {
            assert!(std::time::Instant::now() < deadline, "child did not acquire receipt");
            assert!(child.0.try_wait().unwrap().is_none());
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(state_at(&path, "child", 9), Some(StopState::Closing));
        let lock = OpenOptions::new().read(true).write(true).open(path.with_extension("lock")).unwrap();
        lock.try_lock_exclusive().unwrap();
        drop(lock);
        assert!(RequestedStop::begin_at(path.clone(), "child", 9).is_err());
        std::fs::write(path.with_extension("exit"), b"exit").unwrap();
        assert_eq!(child.0.wait().unwrap().code(), Some(23));
        assert_eq!(state_at(&path, "child", 9), None);
        RequestedStop::begin_at(path.clone(), "child", 9).unwrap().finish(true).unwrap();
        assert_eq!(state_at(&path, "child", 9), Some(StopState::Offline));
    }
}

//! A session-owned ACP lifecycle claim. The controller file lock only
//! serializes claim publication, not the process lifetime or its cleanup.

use anyhow::{ensure, Context};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

type ClaimKey = (u64, uuid::Uuid);
static ACTIVE_CLAIMS: LazyLock<Mutex<HashSet<ClaimKey>>> = LazyLock::new(Default::default);

struct LocalClaim(ClaimKey);

impl LocalClaim {
    fn register(identity: &ClaimIdentity) -> Self {
        let key = (identity.generation, identity.nonce);
        ACTIVE_CLAIMS.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(key);
        Self(key)
    }

    fn includes(identity: &ClaimIdentity) -> bool {
        ACTIVE_CLAIMS.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&(identity.generation, identity.nonce))
    }
}

impl Drop for LocalClaim {
    fn drop(&mut self) {
        ACTIVE_CLAIMS.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&self.0);
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ClaimIdentity {
    pid: u32,
    process_started_at: DateTime<Utc>,
    generation: u64,
    nonce: uuid::Uuid,
}

fn read_claim(path: &Path) -> anyhow::Result<Option<ClaimIdentity>> {
    const MAX_BYTES: usize = 1024;
    let file = match fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut bytes = Vec::new();
    file.take((MAX_BYTES + 1) as u64).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= MAX_BYTES, "ACP controller claim is too large");
    Ok(Some(serde_json::from_slice(&bytes).context("invalid ACP controller claim")?))
}

fn owner_is_live(claim: &ClaimIdentity) -> anyhow::Result<bool> {
    use crate::platform::process::{process_is_running, process_started_at};
    if !process_is_running(claim.pid) {
        return Ok(false);
    }
    // A live PID with a different birth time is a recycled PID. An
    // unreadable identity is not permission to replace this claim.
    Ok(process_started_at(claim.pid)? == claim.process_started_at)
}

pub(super) struct ControllerClaim {
    path: PathBuf,
    identity: ClaimIdentity,
    // Dropped after the filesystem cleanup attempt, even when unlink fails.
    _local: LocalClaim,
}

impl ControllerClaim {
    pub(super) fn acquire(state_dir: &Path, generation: u64) -> anyhow::Result<Self> {
        let path = state_dir.join("controller-claim.json");
        let observed = read_claim(&path)?;
        let pid = std::process::id();
        let identity = ClaimIdentity {
            pid,
            process_started_at: crate::platform::process::process_started_at(pid)?,
            generation,
            nonce: uuid::Uuid::new_v4(),
        };
        if let Some(previous) = &observed {
            let active = if previous.pid == identity.pid && previous.process_started_at == identity.process_started_at {
                LocalClaim::includes(previous)
            } else {
                owner_is_live(previous)?
            };
            ensure!(!active, "DSH lifecycle busy");
        }
        let local = LocalClaim::register(&identity);
        let prepared = state_dir.join(format!(".controller-claim-{}.json", identity.nonce));
        crate::config::atomic::write_private_pretty_json_atomic(&prepared, &identity, "ACP controller claim")?;
        let published = (|| -> anyhow::Result<()> {
            let file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(state_dir.join("controller.lock"))?;
            fs2::FileExt::try_lock_exclusive(&file).context("DSH lifecycle busy")?;
            ensure!(read_claim(&path)? == observed, "DSH lifecycle claim changed");
            // The private claim is already written and synced. Publish its
            // name atomically while holding the short compare/replace lock.
            fs::rename(&prepared, &path).context("publish ACP controller claim")
        })();
        if let Err(error) = published {
            let _ = fs::remove_file(&prepared);
            return Err(error);
        }
        Ok(Self { path, identity, _local: local })
    }

    pub(super) fn check_generation(&self, generation: u64) -> anyhow::Result<()> {
        ensure!(
            self.identity.generation == generation && read_claim(&self.path)?.as_ref() == Some(&self.identity),
            "DSH lifecycle claim changed"
        );
        Ok(())
    }
}

impl Drop for ControllerClaim {
    fn drop(&mut self) {
        // Another controller cannot publish over this live process's exact
        // claim. A concurrent acquirer revalidates the observed claim under the
        // publication lock, so release does not need to wait on that lock.
        if read_claim(&self.path).is_ok_and(|actual| actual.as_ref() == Some(&self.identity)) {
            if let Err(error) = fs::remove_file(&self.path) {
                eprintln!("ACP controller claim release failed: {error}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acp_controller_claim_leaves_lock_available_during_work() {
        let dir = std::env::temp_dir().join(format!("cutex-controller-{}", uuid::Uuid::new_v4()));
        crate::profiles::materialize::create_private_dir_all(&dir).unwrap();
        let claim = ControllerClaim::acquire(&dir, 7).unwrap();
        let controller = OpenOptions::new().read(true).write(true).open(dir.join("controller.lock")).unwrap();
        fs2::FileExt::try_lock_exclusive(&controller).unwrap();
        fs2::FileExt::unlock(&controller).unwrap();
        assert!(ControllerClaim::acquire(&dir, 8).is_err());
        assert!(claim.check_generation(7).is_ok());
        assert!(claim.check_generation(8).is_err());
        drop(claim);
        assert!(ControllerClaim::acquire(&dir, 8).is_ok());
        drop(controller);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn acp_controller_claim_replaces_recycled_pid_but_not_live_owner() {
        let dir = std::env::temp_dir().join(format!("cutex-controller-{}", uuid::Uuid::new_v4()));
        crate::profiles::materialize::create_private_dir_all(&dir).unwrap();
        let path = dir.join("controller-claim.json");
        let old = ClaimIdentity {
            pid: std::process::id(),
            process_started_at: DateTime::from_timestamp(0, 0).unwrap(),
            generation: 6,
            nonce: uuid::Uuid::new_v4(),
        };
        crate::config::atomic::write_private_pretty_json_atomic(&path, &old, "test stale claim").unwrap();
        let replacement = ControllerClaim::acquire(&dir, 7).unwrap();
        assert_ne!(replacement.identity, old);
        assert!(ControllerClaim::acquire(&dir, 7).is_err());
        drop(replacement);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn acp_controller_claim_can_replace_its_own_released_nonce() {
        let dir = std::env::temp_dir().join(format!("cutex-controller-{}", uuid::Uuid::new_v4()));
        crate::profiles::materialize::create_private_dir_all(&dir).unwrap();
        let claim = ControllerClaim::acquire(&dir, 7).unwrap();
        let old = fs::read(&claim.path).unwrap();
        let path = claim.path.clone();
        assert!(ControllerClaim::acquire(&dir, 7).is_err());
        drop(claim);
        // The same on-disk bytes can remain after an unsuccessful unlink.
        fs::write(&path, old).unwrap();
        let replacement = ControllerClaim::acquire(&dir, 7).unwrap();
        assert!(replacement.check_generation(7).is_ok());
        drop(replacement);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn acp_controller_claim_child() {
        let Some(dir) = std::env::var_os("CUTEX_ACP_CLAIM_TEST_CHILD") else { return };
        let dir = PathBuf::from(dir);
        let _claim = ControllerClaim::acquire(&dir, 3).unwrap();
        fs::write(dir.join("ready"), []).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !dir.join("exit").exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        std::process::exit(23); // leave the durable claim without running Drop
    }

    #[test]
    fn acp_controller_claim_recovers_after_controller_process_exit() {
        let dir = std::env::temp_dir().join(format!("cutex-controller-{}", uuid::Uuid::new_v4()));
        crate::profiles::materialize::create_private_dir_all(&dir).unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "runtime::dsh::controller::tests::acp_controller_claim_child"])
            .env("CUTEX_ACP_CLAIM_TEST_CHILD", &dir)
            .spawn().unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !dir.join("ready").exists() {
            if std::time::Instant::now() >= deadline || child.try_wait().unwrap().is_some() {
                let _ = child.kill();
                let _ = child.wait();
                panic!("private controller child did not publish");
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let refused_while_alive = ControllerClaim::acquire(&dir, 4).is_err();
        fs::write(dir.join("exit"), []).unwrap();
        assert_eq!(child.wait().unwrap().code(), Some(23));
        assert!(refused_while_alive);
        assert!(dir.join("controller-claim.json").exists());
        assert!(ControllerClaim::acquire(&dir, 4).is_ok());
        fs::remove_dir_all(dir).unwrap();
    }
}

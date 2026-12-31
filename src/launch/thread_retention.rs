//! Preserve daemon-owned native thread trees across a client disconnection.
//! Older pinned runtimes remain launchable; an unknown config key is not proof
//! that they implement retention. Probe the verified app-server before opting in.
use super::{
    command::LaunchCommand,
    stock::{StockBundle, VerifiedFile},
};
use crate::agent_management::LaunchFileStamp;
use anyhow::Context;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Condvar, Mutex},
    time::{Duration, Instant},
};

#[derive(Clone, PartialEq, Eq)]
struct Key {
    sha256: String,
    stamp: LaunchFileStamp,
}

enum Probe {
    Running,
    Known(bool),
    Failed(Instant),
}

const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
const FAILURE_RETRY: Duration = Duration::from_secs(15);
static CACHE: Mutex<Option<HashMap<PathBuf, (Key, Probe)>>> = Mutex::new(None);
static CHANGED: Condvar = Condvar::new();

/// Probe the exact binary without opening its config or credentials.
pub(crate) fn supports_same_service_context(
    file: &VerifiedFile,
    home: &Path,
) -> anyhow::Result<bool> {
    static SUPPORT: Mutex<Option<HashMap<PathBuf, (Key, bool)>>> = Mutex::new(None);
    let before = key(file)?;
    if let Some(known) = SUPPORT
        .lock()
        .map_err(|_| anyhow::anyhow!("Native context capability cache unavailable"))?
        .as_ref()
        .and_then(|cache| cache.get(&file.path))
        .filter(|(key, _)| key == &before)
        .map(|(_, supported)| *supported)
    {
        file.require_launch_stamp(&before.stamp)?;
        return Ok(known);
    }
    file.validate()?;
    let result = match crate::profiles::native_models::run_cli(
        file,
        &["--same-service-context-capability"],
        home,
        PROBE_TIMEOUT,
    ) {
        Ok(output) => {
            serde_json::from_slice::<serde_json::Value>(&output)?
                .get("sameServiceContextVersion")
                .and_then(serde_json::Value::as_u64)
                == Some(1)
        }
        Err(error)
            if error
                .downcast_ref::<crate::profiles::native_models::NativeCliExit>()
                .is_some_and(|exit| exit.status.code() == Some(2)) =>
        {
            false
        }
        Err(error) => return Err(error),
    };
    file.require_launch_stamp(&before.stamp)?;
    let mut support = SUPPORT
        .lock()
        .map_err(|_| anyhow::anyhow!("Native context capability cache unavailable"))?;
    let entries = support.get_or_insert_with(HashMap::new);
    if entries.len() >= 256 {
        entries.clear();
    }
    entries.insert(file.path.clone(), (before, result));
    Ok(result)
}

struct ProbeReservation<'a> {
    path: &'a Path,
    key: &'a Key,
}

impl Drop for ProbeReservation<'_> {
    fn drop(&mut self) {
        if let Ok(mut cache) = CACHE.lock() {
            if let Some((key, state)) = cache
                .as_mut()
                .and_then(|entries| entries.get_mut(self.path))
            {
                if key == self.key && matches!(state, Probe::Running) {
                    *state = Probe::Failed(Instant::now());
                    CHANGED.notify_all();
                }
            }
        }
    }
}

fn key(file: &VerifiedFile) -> anyhow::Result<Key> {
    Ok(Key {
        sha256: file.sha256.as_str().to_owned(),
        stamp: file.launch_stamp()?,
    })
}

fn advertised(bytes: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(bytes)
        .ok()
        .and_then(|v| {
            v.get("threadRetentionVersion")
                .and_then(serde_json::Value::as_u64)
        })
        == Some(1)
}

fn supported(file: &VerifiedFile, home: &Path) -> anyhow::Result<bool> {
    supported_with_retry(file, home, FAILURE_RETRY)
}

fn supported_with_retry(file: &VerifiedFile, home: &Path, retry: Duration) -> anyhow::Result<bool> {
    let before = key(file).context("native thread-retention probe executable unavailable")?;
    let deadline = Instant::now() + PROBE_TIMEOUT + Duration::from_secs(1);
    let mut cache = CACHE
        .lock()
        .map_err(|_| anyhow::anyhow!("native retention cache poisoned"))?;
    loop {
        let entries = cache.get_or_insert_with(HashMap::new);
        match entries.get(&file.path).filter(|(key, _)| key == &before) {
            Some((_, Probe::Known(result))) => {
                let support = *result;
                drop(cache);
                file.require_launch_stamp(&before.stamp)?;
                return Ok(support);
            }
            Some((_, Probe::Failed(at))) if at.elapsed() < retry => {
                anyhow::bail!("native thread-retention capability probe recently failed; retry launch shortly");
            }
            Some((_, Probe::Running)) => {
                let wait = deadline.saturating_duration_since(Instant::now());
                anyhow::ensure!(
                    !wait.is_zero(),
                    "native thread-retention capability probe is still running; retry launch"
                );
                cache = CHANGED
                    .wait_timeout(cache, wait)
                    .map_err(|_| anyhow::anyhow!("native retention cache poisoned"))?
                    .0;
            }
            _ => {
                entries.insert(file.path.clone(), (before.clone(), Probe::Running));
                break;
            }
        }
    }
    drop(cache);
    let _reservation = ProbeReservation {
        path: &file.path,
        key: &before,
    };
    let result = probe_file(file, home, &before);
    let mut cache = CACHE
        .lock()
        .map_err(|_| anyhow::anyhow!("native retention cache poisoned"))?;
    if let Some((cached, probe)) = cache
        .as_mut()
        .and_then(|entries| entries.get_mut(&file.path))
    {
        if *cached == before && matches!(probe, Probe::Running) {
            *probe = match &result {
                Ok(supported) => Probe::Known(*supported),
                Err(_) => Probe::Failed(Instant::now()),
            };
        }
    }
    CHANGED.notify_all();
    result
}

fn probe_file(file: &VerifiedFile, home: &Path, before: &Key) -> anyhow::Result<bool> {
    file.validate()?;
    file.require_launch_stamp(&before.stamp)?;
    let result = match crate::profiles::native_models::run_cli(
        file,
        &["--thread-retention-capability"],
        home,
        PROBE_TIMEOUT,
    ) {
        Ok(bytes) => advertised(&bytes),
        // Older clap-based natives reject the unknown probe with exit 2.
        // Operational failures must abort this launch, never cache a false
        // capability result or start a new native without its retention policy.
        Err(error)
            if error
                .downcast_ref::<crate::profiles::native_models::NativeCliExit>()
                .is_some_and(|exit| exit.status.code() == Some(2)) =>
        {
            false
        }
        Err(error) => {
            return Err(
                error.context("native thread-retention capability probe failed; retry launch")
            )
        }
    };
    file.require_launch_stamp(&before.stamp)?;
    Ok(result)
}

fn override_for(launch: LaunchCommand, supported: bool) -> LaunchCommand {
    if supported {
        launch.arg("-c").arg("thread_unload_enabled=false")
    } else {
        launch
    }
}

/// Called after profile/shared overrides, only for the owned server process.
/// Remote TUI clients, Claude adapters, and temporary bootstrap servers do not
/// pass through this policy.
pub fn apply(
    launch: LaunchCommand,
    bundle: &StockBundle,
    home: &Path,
) -> anyhow::Result<LaunchCommand> {
    let support = bundle.common_ingress() && supported(&bundle.executable, home)?;
    Ok(override_for(launch, support))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retention_requires_exact_advertised_contract_and_preserves_old_launches() {
        for bytes in [
            b"{}".as_slice(),
            br#"{"threadRetentionVersion":true}"#,
            br#"{"threadRetentionVersion":2}"#,
            b"not json",
        ] {
            assert!(!advertised(bytes));
        }
        assert!(advertised(br#"{"threadRetentionVersion":1}"#));
        let launch = LaunchCommand::new("native").args(["-c", "thread_unload_enabled=true"]);
        assert_eq!(override_for(launch.clone(), false), launch);
        assert_eq!(
            &override_for(launch, true).args[2..],
            &["-c", "thread_unload_enabled=false"]
        );
    }

    #[test]
    fn unwound_probe_reservation_expires_instead_of_leaving_waiters_stuck() {
        let path = std::env::current_exe().unwrap();
        let file = VerifiedFile {
            path: path.clone(),
            sha256: crate::role_revision::Sha256::new("0".repeat(64)).unwrap(),
        };
        let key = key(&file).unwrap();
        let reservation = std::panic::catch_unwind(|| {
            CACHE
                .lock()
                .unwrap()
                .get_or_insert_with(HashMap::new)
                .insert(path.clone(), (key.clone(), Probe::Running));
            let _reservation = ProbeReservation {
                path: &path,
                key: &key,
            };
            panic!("fixture probe unwound");
        });
        assert!(reservation.is_err());
        let mut cache = CACHE.lock().unwrap();
        let (_, status) = cache.as_mut().unwrap().remove(&path).unwrap();
        assert!(matches!(status, Probe::Failed(at) if at.elapsed() < FAILURE_RETRY));
    }

    #[cfg(unix)]
    #[test]
    fn verified_probe_is_cached_and_binary_replacement_is_rejected() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("cutex-retention-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("native");
        std::fs::write(&path, b"#!/bin/sh\n[ \"$1\" = --thread-retention-capability ] || exit 2\n[ ! -e \"$CODEX_HOME/no-probe\" ] || exit 1\nprintf '{\"threadRetentionVersion\":1}'\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        let file = VerifiedFile {
            path: path.clone(),
            sha256: crate::agent_management::file_sha256(&path).unwrap(),
        };
        assert!(supported(&file, &dir).unwrap());
        // Cached lookups do not need to execute the binary again.
        std::fs::write(dir.join("no-probe"), b"").unwrap();
        assert!(supported(&file, &dir).unwrap());
        std::fs::write(&path, b"replaced").unwrap();
        assert!(supported(&file, &dir).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn operational_probe_failure_backs_off_and_legacy_exit_two_still_launches() {
        use std::os::unix::fs::PermissionsExt;
        let dir =
            std::env::temp_dir().join(format!("cutex-retention-retry-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("native");
        std::fs::write(&path, b"#!/bin/sh\n[ -e \"$CODEX_HOME/ready\" ] || exit 1\nprintf '{\"threadRetentionVersion\":1}'\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        let file = VerifiedFile {
            path: path.clone(),
            sha256: crate::agent_management::file_sha256(&path).unwrap(),
        };
        assert!(supported(&file, &dir).is_err());
        std::fs::write(dir.join("ready"), b"ready").unwrap();
        assert!(supported(&file, &dir)
            .unwrap_err()
            .to_string()
            .contains("recently failed"));
        assert!(
            supported_with_retry(&file, &dir, Duration::ZERO).unwrap(),
            "retry unchanged binary after backoff"
        );
        let legacy = dir.join("legacy");
        std::fs::write(&legacy, b"#!/bin/sh\nexit 2\n").unwrap();
        std::fs::set_permissions(&legacy, std::fs::Permissions::from_mode(0o700)).unwrap();
        let legacy = VerifiedFile {
            sha256: crate::agent_management::file_sha256(&legacy).unwrap(),
            path: legacy,
        };
        assert!(!supported(&legacy, &dir).unwrap());
        std::fs::remove_dir_all(dir).unwrap();
    }
}

use std::fs::{self, File};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context};
use chrono::TimeDelta;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::{Blocker, Checkpoint, Operation, Plan, Session, SessionStatus, State, Timestamp};

pub(crate) const ROOT_ENV: &str = "CUTEX_MAINTENANCE_ROOT";

fn configured_root() -> anyhow::Result<Option<PathBuf>> {
    if let Some(root) = crate::config::env::var_os(ROOT_ENV) {
        return Ok(Some(PathBuf::from(root)));
    }
    // A provisioned sibling is visible to the daemon, Bus, CLI and detached
    // kit even when their launch environments do not share overrides.
    let state_dir = crate::config::paths::config_dir()?;
    let Some(name) = state_dir.file_name() else {
        return Ok(None);
    };
    let mut name = name.to_os_string();
    name.push(".maintenance-v1");
    let root = state_dir.with_file_name(name);
    Ok(root.try_exists()?.then_some(root))
}

pub(crate) fn is_configured() -> bool {
    configured_root().is_ok_and(|root| root.is_some())
}

/// Local operating-system account boundary shared by the supervisor, daemon
/// and Agent Bus. This root must be excluded from predecessor snapshots.
pub(crate) struct Store {
    pub(super) root: PathBuf,
    host_id: String,
}

/// Written by the detached supervisor after verifying the plan and the
/// predecessor. Management only consumes plans while that supervisor is live.
#[derive(Serialize, Deserialize)]
pub(crate) struct SupervisorStatus {
    pub host_id: String,
    pub observed_at: Timestamp,
    pub pid: u32,
    pub started_at: Timestamp,
    pub plans: Vec<Plan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    launcher: Option<KitLauncher>,
}

#[derive(Serialize, Deserialize)]
struct KitLauncher {
    pid: u32,
    started_at: Timestamp,
}

pub(crate) struct SupervisorLease<'a> {
    store: &'a Store,
    _lock: File,
}

impl SupervisorLease<'_> {
    pub(crate) fn observe(
        &self,
        id: uuid::Uuid,
        revision: u64,
        sessions: Vec<Session>,
        blockers: Vec<Blocker>,
        now: Timestamp,
    ) -> anyhow::Result<()> {
        self.store.update(|state| {
            let previous = state.at_revision(id, revision)?;
            let mut snapshot = previous.clone();
            snapshot.sessions = sessions;
            for prior in &previous.sessions {
                if !snapshot
                    .sessions
                    .iter()
                    .any(|row| row.session_id == prior.session_id)
                {
                    let mut missing = prior.clone();
                    if prior.status != SessionStatus::Offline {
                        missing.status = SessionStatus::Unavailable;
                        missing.blocking_reason = Some("recipient_missing_from_inventory".into());
                    }
                    snapshot.sessions.push(missing);
                }
            }
            self.store.update_delivery_counts(&mut snapshot)?;
            state.observe(id, revision, snapshot.sessions, blockers, now)
        })
    }

    pub(crate) fn publish(&self, observed_at: Timestamp, plans: &[Plan]) -> anyhow::Result<()> {
        let pid = std::process::id();
        let started_at = crate::platform::process::process_started_at(pid)?;
        let launcher = crate::config::env::var("CUTEX_MAINTENANCE_KIT_LAUNCHER_PID").ok()
            .and_then(|pid| pid.parse::<u32>().ok().filter(|pid| *pid > 0))
            .and_then(|pid| {
                let launch_time = crate::platform::process::process_started_at(pid).ok()?;
                (launch_time <= started_at).then_some(KitLauncher { pid, started_at: launch_time })
            });
        let status = SupervisorStatus {
            host_id: self.store.host_id.clone(),
            observed_at,
            plans: plans.to_vec(),
            pid,
            started_at,
            launcher,
        };
        crate::config::atomic::write_private_pretty_json_atomic(
            &self.store.root.join("supervisor.json"),
            &status,
            "maintenance supervisor status",
        )
    }

    pub(crate) fn checkpoint(
        &self,
        operation_id: uuid::Uuid,
        expected_revision: u64,
        evidence: Checkpoint,
        now: Timestamp,
    ) -> anyhow::Result<()> {
        let _dispatch_fence = if matches!(evidence, Checkpoint::SnapshotFence { .. } | Checkpoint::BacklogResolved) {
            Some(
                self.store
                    .try_dispatch_lock(true)?
                    .context("maintenance dispatches are still in flight")?,
            )
        } else {
            None
        };
        self.store.update(|state| {
            if let Some(op) = state
                .operation
                .as_mut()
                .filter(|op| op.operation_id == operation_id)
            {
                if matches!(evidence, Checkpoint::BacklogResolved) {
                    self.store.update_delivery_counts(op)?;
                }
            }
            state.checkpoint(operation_id, expected_revision, evidence, now)
        })
    }
}

impl Store {
    /// Give a source scan and its inbox registrations one side of the same
    /// boundary as the terminal checkpoint. Release it before native IO.
    pub(crate) fn begin_source_scan(&self) -> anyhow::Result<Option<(File, Operation)>> {
        let Some(lease) = self.try_dispatch_lock(false)? else {
            return Ok(None);
        };
        Ok(self.read()?.operation.filter(|op| !op.phase.terminal()).map(|op| (lease, op)))
    }

    pub(crate) fn mark_release_scan(
        &self,
        operation_id: uuid::Uuid,
        scanner: super::ReleaseScan,
    ) -> anyhow::Result<()> {
        self.update(|state| {
            let Some(op) = state.operation.as_mut().filter(|op| {
                op.operation_id == operation_id && op.phase == super::Phase::Releasing
            }) else {
                return Ok(());
            };
            if op.release_scans.insert(scanner) {
                state.bump_operation();
            }
            Ok(())
        })
    }

    pub(crate) fn publish_delivery_counts(&self, operation_id: uuid::Uuid) -> anyhow::Result<()> {
        self.update(|state| self.refresh_delivery_counts(state, operation_id))
    }

    pub(super) fn refresh_delivery_counts(
        &self,
        state: &mut State,
        operation_id: uuid::Uuid,
    ) -> anyhow::Result<()> {
        if let Some(op) = state
            .operation
            .as_mut()
            .filter(|op| op.operation_id == operation_id)
        {
            let before = op.sessions.clone();
            self.update_delivery_counts(op)?;
            if before != op.sessions {
                state.bump_operation();
            }
        }
        Ok(())
    }
    pub(crate) fn configured() -> anyhow::Result<Option<Self>> {
        let Some(root) = configured_root()? else {
            return Ok(None);
        };
        match Self::open_configured(&root) {
            Ok(store) => Ok(Some(store)),
            Err(error) => {
                // An invalid, unused root must not take down runtime dispatch.
                // Preserve the fence if there is any durable operation or
                // supervisor evidence, including when it cannot be inspected.
                for name in ["state.json", "supervisor.json"] {
                    match fs::symlink_metadata(root.join(name)) {
                        Err(missing) if missing.kind() == ErrorKind::NotFound => {}
                        _ => return Err(error),
                    }
                }
                static WARNED: std::sync::Once = std::sync::Once::new();
                WARNED.call_once(|| eprintln!("maintenance root unavailable: {error:#}"));
                Ok(None)
            }
        }
    }

    pub(crate) fn check_configuration() -> anyhow::Result<()> {
        configured_root()?.map(|root| Self::open_configured(&root)).transpose()?;
        Ok(())
    }

    fn open_configured(root: &Path) -> anyhow::Result<Self> {
        let state_dir = crate::config::paths::config_dir()?;
        let root = root.canonicalize().context("open maintenance root")?;
        let state_dir = state_dir.canonicalize()?;
        ensure!(
            !root.starts_with(&state_dir) && !state_dir.starts_with(&root),
            "maintenance root and daemon state must be separate"
        );
        Self::open(root, crate::platform::host::current_host_name())
    }

    pub(crate) fn open(root: PathBuf, host_id: String) -> anyhow::Result<Self> {
        ensure!(root.is_absolute(), "maintenance root must be absolute");
        crate::config::paths::ensure_not_real_state(&root)?;
        validate_root(&root)?;
        Ok(Self { root, host_id })
    }

    pub(crate) fn read(&self) -> anyhow::Result<State> {
        let state = read_json::<State>(&self.root.join("state.json"))?
            .unwrap_or_else(|| State::empty(&self.host_id));
        ensure!(
            state.host_id == self.host_id,
            "maintenance state belongs to another host"
        );
        Ok(state)
    }

    pub(crate) fn supervisor_status(
        &self,
        now: Timestamp,
    ) -> anyhow::Result<Option<SupervisorStatus>> {
        let status = read_json::<SupervisorStatus>(&self.root.join("supervisor.json"))?;
        let now = now.max(chrono::Utc::now());
        let current = status.filter(|status| {
            status.host_id == self.host_id
                && status.observed_at <= now
                && now - status.observed_at < TimeDelta::seconds(15)
                && crate::platform::process::process_started_at(status.pid)
                    .is_ok_and(|started| started == status.started_at)
        });
        if current.is_some() && self.supervise()?.is_some() {
            // A previous process can leave a fresh status file as it exits.
            return Ok(None);
        }
        Ok(current)
    }

    pub(crate) fn waiting_kit_launcher_pid(&self) -> anyhow::Result<Option<u32>> {
        // A hung kit may no longer publish fresh heartbeats. Require the live
        // bridge and launcher identities as well as a held supervisor lease.
        let status = read_json::<SupervisorStatus>(&self.root.join("supervisor.json"))?;
        let launcher = status.filter(|status| {
            status.host_id == self.host_id && crate::platform::process::process_started_at(status.pid)
                .is_ok_and(|started| started == status.started_at)
        }).and_then(|status| status.launcher).filter(|launcher| {
            crate::platform::process::process_started_at(launcher.pid)
                .is_ok_and(|started| started == launcher.started_at)
        });
        if launcher.is_none() || self.supervise()?.is_some() {
            return Ok(None);
        }
        Ok(launcher.map(|launcher| launcher.pid))
    }

    pub(crate) fn supervise(&self) -> anyhow::Result<Option<SupervisorLease<'_>>> {
        let lock = try_lock(open_lock(&self.root.join("supervisor.lock"))?, true)?;
        Ok(lock.map(|lock| SupervisorLease {
            store: self,
            _lock: lock,
        }))
    }

    pub(crate) fn try_kit_writes(&self) -> anyhow::Result<Option<File>> {
        try_lock(open_lock(&self.root.join("kit-writers.lock"))?, true)
            .context("lock maintenance kit host mutations")
    }

    /// The supervisor holds the exclusive lease from the final dispatch
    /// drain check through the kit's writer fence. Producers only try-lock.
    pub(crate) fn try_dispatch_lock(&self, exclusive: bool) -> anyhow::Result<Option<File>> {
        try_lock(open_lock(&self.root.join("dispatch.lock"))?, exclusive)
            .context("lock maintenance dispatch fence")
    }

    pub(crate) fn update<T>(
        &self,
        change: impl FnOnce(&mut State) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let lock = open_lock(&self.root.join("state.lock"))?;
        fs2::FileExt::lock_exclusive(&lock).context("lock maintenance state")?;
        let mut state = self.read()?;
        let revision = state.revision;
        let pending_notices = state.pending_notices.len();
        let result = change(&mut state)?;
        if state.revision != revision || state.pending_notices.len() != pending_notices {
            crate::config::atomic::write_private_pretty_json_atomic(
                &self.root.join("state.json"),
                &state,
                "maintenance state",
            )?;
        }
        Ok(result)
    }
}

fn try_lock(file: File, exclusive: bool) -> anyhow::Result<Option<File>> {
    let result = if exclusive {
        fs2::FileExt::try_lock_exclusive(&file)
    } else {
        fs2::FileExt::try_lock_shared(&file)
    };
    match result {
        Ok(()) => Ok(Some(file)),
        Err(error) if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() => {
            Ok(None)
        }
        Err(error) => Err(error.into()),
    }
}

fn read_json<T: DeserializeOwned>(path: &Path) -> anyhow::Result<Option<T>> {
    match fs::read(path) {
        Ok(contents) => Ok(Some(
            serde_json::from_slice(&contents).context("decode maintenance state")?,
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).context("read maintenance state"),
    }
}

#[cfg(windows)]
fn validate_root(path: &Path) -> anyhow::Result<()> {
    crate::platform::private_fs::open_validated_directory(path)?;
    Ok(())
}

#[cfg(unix)]
fn validate_root(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let meta = fs::symlink_metadata(path)?;
    ensure!(
        meta.is_dir() && meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o077 == 0,
        "maintenance root must be an owner-private directory"
    );
    Ok(())
}

#[cfg(windows)]
fn open_lock(path: &Path) -> anyhow::Result<File> {
    Ok(crate::platform::private_fs::open_private_file_path(
        path, true, false,
    )?)
}

#[cfg(unix)]
fn open_lock(path: &Path) -> anyhow::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    Ok(fs::OpenOptions::new()
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)?)
}

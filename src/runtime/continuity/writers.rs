//! Offline gate for runtime writers after the runner drained active turns,
//! excluded launches and stopped both services. This never signals a child,
//! connects to an adapter, reads an account, or changes the session store.
use super::{session_error, CutexSessionRecord};
use crate::platform::process::{process_liveness, process_started_at};
use crate::session::boot_fence::{SPAWN_WINDOW_SECS, START_TOLERANCE_SECS};
use crate::session::model::CutexSessionRuntimeBackend as Backend;
use crate::upgrade::backup::{STATE_DIRS, STATE_FILES};
use anyhow::{ensure, Context, Result};
use std::path::{Path, PathBuf};

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct StartTimeChanged;

#[cfg(target_os = "linux")]
impl std::fmt::Display for StartTimeChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("runtime start time changed on Linux")
    }
}

#[cfg(target_os = "linux")]
impl std::error::Error for StartTimeChanged {}

fn writer_failure(id: &str, _error: anyhow::Error, fallback: &'static str) -> anyhow::Error {
    #[cfg(target_os = "linux")]
    if _error.is::<StartTimeChanged>() {
        return session_error(
            id,
            "runtime start time changed on Linux (possible system clock adjustment or PID reuse); take the managed session offline before retrying the upgrade",
        );
    }
    session_error(id, fallback)
}

pub(super) fn preflight(records: &[CutexSessionRecord]) -> Result<()> {
    for record in records {
        inspect(None, record, process_liveness).map_err(|error| {
            writer_failure(
                &record.cutex_session_id,
                error,
                "unresolved launch or runtime identity",
            )
        })?;
    }
    Ok(())
}

pub fn require_stopped_writers(home: &Path) -> Result<()> {
    let records = super::store::saved_records(home)?;
    let root = home
        .canonicalize()
        .context("runtime writer boundary unavailable")?;
    let mut protected = Vec::new();
    if records.iter().any(|row| row.app_server_runtime.is_some()) {
        for relative in STATE_DIRS.iter().chain(STATE_FILES) {
            let target = root.join(relative);
            if target.try_exists()? {
                let resolved = target.canonicalize()?;
                ensure!(
                    resolved.starts_with(&root),
                    "backup target leaves data root"
                );
                protected.push(resolved);
            }
            protected.push(target);
        }
    }
    for record in &records {
        inspect(Some(&protected), record, process_liveness).map_err(|error| {
            writer_failure(
                &record.cutex_session_id,
                error,
                "runtime writer still active or unverified",
            )
        })?;
    }
    Ok(())
}

// None is an advisory pre-stop check. Some, even an empty slice, requires
// proof that every surviving writer is separated from the backup.
fn inspect(
    protected: Option<&[PathBuf]>,
    record: &CutexSessionRecord,
    live: impl Fn(u32) -> Option<bool>,
) -> Result<()> {
    inspect_with(protected, record, live, process_started_at, image)
}

pub(super) fn inspect_with(
    protected: Option<&[PathBuf]>,
    record: &CutexSessionRecord,
    live: impl Fn(u32) -> Option<bool>,
    mut started_at: impl FnMut(u32) -> Result<chrono::DateTime<chrono::Utc>>,
    read_image: impl FnOnce(u32) -> Result<PathBuf>,
) -> Result<()> {
    let running = |pid| -> Result<bool> {
        ensure!(pid != 0, "invalid runtime pid");
        #[cfg(unix)]
        ensure!(pid <= i32::MAX as u32, "invalid runtime pid");
        live(pid).context("runtime liveness unknown")
    };
    // pending_launch_id is legacy heartbeat correlation. It cannot on its
    // own prove an in-flight spawn. A management crash fence, however, may
    // cover an unpublished child and must never expire merely by age.
    ensure!(
        record.app_server_launch_claim_id.is_none(),
        "unresolved runtime launch"
    );
    if let Some(pid) = record.alden_pid {
        ensure!(
            !running(pid)? || protected.is_none(),
            "Alden supervisor still running"
        );
    }
    let binding = record.app_server_runtime.as_ref();
    let Some(pid) = record.runtime_pid.or_else(|| binding.map(|b| b.pid)) else {
        ensure!(
            record.current_runtime_agent_id.is_none(),
            "unresolved runtime claim"
        );
        return Ok(());
    };
    ensure!(
        binding.is_none_or(|b| b.pid == pid),
        "conflicting runtime pid"
    );
    if !running(pid)? {
        return Ok(());
    }
    let binding = binding.context("no runtime occurrence evidence")?;
    // Managed launches record the wall clock after spawn. Apply the same
    // asymmetric window as boot_fence, without rounding subsecond offsets.
    let recorded = chrono::DateTime::parse_from_rfc3339(binding.started_at.trim())?.to_utc();
    let first = started_at(pid)?;
    let delta = first.signed_duration_since(recorded);
    if delta < chrono::Duration::seconds(-SPAWN_WINDOW_SECS)
        || delta > chrono::Duration::seconds(START_TOLERANCE_SECS)
    {
        // Linux reconstructs wall time from ticks and btime. A clock step
        // can look like PID reuse, so this is not proof the writer exited.
        #[cfg(target_os = "linux")]
        return Err(StartTimeChanged.into());
        #[cfg(not(target_os = "linux"))]
        return Ok(());
    }
    let Some(protected) = protected else {
        return Ok(());
    };
    // Claude state / account and Kimi state / membership stores are backed
    // up even when the conversation has no active turn.
    ensure!(
        record.claude_session.is_none(),
        "adapter may still write managed state"
    );
    separate(protected, Path::new(&binding.runtime_dir))?;
    let journal = Path::new(&binding.diagnostic_journal_path);
    separate(
        protected,
        journal
            .parent()
            .context("runtime journal directory missing")?,
    )?;
    if journal.try_exists()? {
        separate(protected, journal)?;
    }
    let executable = match (
        &record.runtime_backend,
        &record.explicit_launch,
        &record.dsh_session,
    ) {
        (Backend::Host | Backend::HostForeground, Some(contract), None) => {
            separate(protected, &contract.native_home)?;
            let bundle =
                super::manifest(&contract.bundle_manifest, contract.bundle_sha256.as_str())?;
            bundle.executable.validate()?;
            bundle.executable.path
        }
        (Backend::Dsh | Backend::Antigravity, None, Some(acp))
            if acp.flavor.backend() == record.runtime_backend =>
        {
            separate(protected, &acp.state_dir)?;
            separate(protected, &acp.state_dir.join("home"))?;
            acp.node.clone()
        }
        _ => anyhow::bail!("runtime may write managed state"),
    };
    ensure!(executable.is_absolute(), "relative runtime image");
    let observed = read_image(pid);
    // The two OS samples bracket the image lookup. Unlike the recorded
    // spawn time, these must describe exactly the same occurrence.
    if started_at(pid)? != first {
        #[cfg(target_os = "linux")]
        return Err(StartTimeChanged.into());
        #[cfg(not(target_os = "linux"))]
        return Ok(());
    }
    ensure!(
        observed? == executable.canonicalize()?,
        "unverified runtime image"
    );
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
fn image(pid: u32) -> Result<PathBuf> {
    Ok(crate::platform::process::process_executable(pid)?.canonicalize()?)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn image(_: u32) -> Result<PathBuf> {
    anyhow::bail!("process image unavailable")
}

/// Check both directions: an entire output tree inside a saved tree and
/// an output tree enclosing a saved file both intersect the snapshot.
fn separate(protected: &[PathBuf], path: &Path) -> Result<()> {
    ensure!(path.is_absolute(), "relative runtime output");
    let physical = path.canonicalize()?;
    for saved in protected {
        ensure!(
            !physical.starts_with(saved) && !saved.starts_with(&physical),
            "runtime output intersects managed storage"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_unknown_and_unpublished_occurrences_are_distinct() {
        let mut row = CutexSessionRecord::new(
            "fixture".into(),
            None,
            "local".into(),
            "unused".into(),
            None,
        )
        .unwrap();
        let unused: Option<&[PathBuf]> = Some(&[]);
        row.runtime_backend = Backend::ClaudeSubscription;
        row.runtime_pid = Some(55);
        assert!(inspect(unused, &row, |_| Some(false)).is_ok());
        assert!(inspect(unused, &row, |_| Some(true)).is_err());
        assert!(inspect(unused, &row, |_| None).is_err());
        row.runtime_pid = Some(0);
        assert!(inspect(unused, &row, |_| Some(false)).is_err());
        row.runtime_pid = None;
        row.pending_launch_id = Some("legacy-heartbeat".into());
        assert!(inspect(unused, &row, |_| None).is_ok());
        row.app_server_launch_claim_id = Some("unpublished".into());
        assert!(inspect(None, &row, |_| Some(false)).is_err());
        assert!(inspect(unused, &row, |_| Some(false)).is_err());
        row.app_server_launch_claim_id = None;
        row.pending_launch_id = None;
        row.alden_pid = Some(22);
        assert!(inspect(unused, &row, |_| None).is_err());
        assert!(inspect(unused, &row, |_| Some(false)).is_ok());
    }
}

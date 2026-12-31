//! Read-only observations and nonblocking exclusion of independent writers.
//! Never signal a PID, install a lock file, or open the service credentials.
use anyhow::{ensure, Context, Result};
use std::{collections::BTreeMap, fs::File, path::{Path, PathBuf}};

const JOB: &str = "runtime/job-service/v1/service.lock";
const LOCKS: &[&str] = &[
    "runtime/task-service/agent-bus-host.lock",
    "notifications/outbound.lock",
    "pan/worker.lock",
    "external-subagents/dispatcher.lock",
    JOB,
];

fn present(path: &Path) -> Result<bool> {
    if !crate::upgrade::layout::checked_directory(path.parent().context("no writer directory")?)? {
        return Ok(false);
    }
    let meta = match path.symlink_metadata() {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        result => result?,
    };
    ensure!(meta.is_file() && !crate::upgrade::layout::linked(&meta), "unsafe writer evidence");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        ensure!(meta.uid() == unsafe { libc::geteuid() } && meta.nlink() == 1, "foreign writer evidence");
    }
    Ok(true)
}

fn external_attempts(home: &Path) -> Result<bool> {
    let path = home.join("external-subagents/v1.sqlite3");
    let wal = present(&path.with_extension("sqlite3-wal"))?;
    let shm = present(&path.with_extension("sqlite3-shm"))?;
    ensure!(!present(&path.with_extension("sqlite3-journal"))? && wal == shm,
        "external subagent database needs recovery");
    if !present(&path)? {
        ensure!(!wal, "orphaned subagent journal");
        return Ok(false);
    }
    crate::store::upgrade::external_attempts_active(&path)
}

fn check_jobs(home: &Path) -> Result<bool> {
    use crate::components::job_service::{Paths, active_jobs};
    let paths = Paths::under(&home.join("runtime"));
    if !present(&paths.state)? { return Ok(false); }
    let state: serde_json::Value = serde_json::from_slice(&std::fs::read(&paths.state)?)?;
    ensure!(state["jobs"].is_object(), "missing Job Service state");
    Ok(!active_jobs(&paths)?.is_empty())
}

fn shared(path: &Path) -> Result<Option<File>> {
    if !present(path)? { return Ok(None); }
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    fs2::FileExt::try_lock_shared(&file).context("writer lock is held")?;
    Ok(Some(file))
}

pub(crate) fn busy(home: &Path) -> Result<Option<&'static str>> {
    if check_jobs(home)? { return Ok(Some("localJob")); }
    if external_attempts(home)? { return Ok(Some("externalSubagent")); }
    // This controller does not own independent Job Service processes.
    // Decline before stopping the managed group if a separate writer remains.
    match shared(&home.join(JOB)) {
        Ok(_) => Ok(None),
        Err(err) if err.downcast_ref::<std::io::Error>().is_some_and(crate::platform::file_lock::lock_contended)
            => Ok(Some("jobServiceWriter")),
        Err(err) => Err(err),
    }
}

fn workers_stopped(home: &Path) -> Result<()> {
    let path = home.join("services/state.json");
    if present(&path)? {
        let workers: BTreeMap<String, crate::services::health::RuntimeSnapshot> =
            serde_json::from_slice(&std::fs::read(path)?)?;
        for state in workers.values() {
            if let Some(pid) = state.pid {
                ensure!(pid != 0 && crate::platform::process::process_liveness(pid) == Some(false),
                    "managed worker still active or unobservable");
            }
        }
    }
    ensure!(!check_jobs(home)? && !external_attempts(home)?, "work arrived during service stop");
    Ok(())
}

// Only a failure of the runtime inventory, after independently proving worker
// exclusion, can be compensated by returning to the unswitched services.
#[derive(Debug)]
pub(crate) struct ContinuityFailure;

impl std::fmt::Display for ContinuityFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("runtime continuity check failed")
    }
}

// Keep the read locks through the snapshot and switch. Existing implementations
// take exclusive locks. Missing files must stay absent and open files must
// still be the same objects on every boundary.
pub(crate) struct Fence {
    home: PathBuf,
    files: Vec<(PathBuf, Option<File>)>,
}
impl Fence {
    pub(crate) fn lock_workers(home: &Path) -> Result<Self> {
        let mut files = Vec::new();
        for name in LOCKS {
            let path = home.join(name);
            let file = shared(&path).with_context(|| format!("residual writer at {name}"))?;
            files.push((path, file));
        }
        let fence = Self {
            home: home.into(),
            files,
        };
        fence.verify_workers()?;
        Ok(fence)
    }

    pub(crate) fn verify(&self) -> Result<()> {
        self.verify_workers()?;
        self.verify_runtime()
    }

    pub(crate) fn verify_runtime(&self) -> Result<()> {
        crate::runtime::continuity::require_stopped_writers(&self.home).context(ContinuityFailure)
    }

    // Sufficient only to restore the original group without touching stores.
    // Snapshot, selection changes and target startup require verify() above.
    pub(crate) fn verify_workers(&self) -> Result<()> {
        for (path, held) in &self.files {
            ensure!(present(path)? == held.is_some(), "writer boundary changed");
            if let Some(file) = held {
                ensure!(
                    same_file::Handle::from_file(file.try_clone()?)?
                        == same_file::Handle::from_path(path)?,
                    "writer lock replaced"
                );
            }
        }
        workers_stopped(&self.home)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn locks_block_writers_until_start_and_reject_replacements() -> Result<()> {
        let home = crate::upgrade::stage::fixtures::temp("writer-locks");
        let empty = Fence::lock_workers(&home).context("initial empty fence")?;
        assert_eq!(fs::read_dir(&home)?.count(), 0);
        for name in LOCKS {
            let path = home.join(name);
            fs::create_dir_all(path.parent().unwrap())?;
            let writer = File::create(&path)?;
            fs2::FileExt::try_lock_exclusive(&writer)
                .with_context(|| format!("initial exclusive writer: {name}"))?;
            assert!(empty.verify().is_err());
            assert!(Fence::lock_workers(&home).is_err());
            if *name == JOB { assert_eq!(busy(&home)?, Some("jobServiceWriter")); }
            drop(writer);
            let fence = Fence::lock_workers(&home)
                .with_context(|| format!("shared fence after writer drop: {name}"))?;
            let new_writer = File::options().write(true).open(&path)?;
            assert!(fs2::FileExt::try_lock_exclusive(&new_writer).is_err());
            drop(fence);
            fs2::FileExt::try_lock_exclusive(&new_writer)
                .with_context(|| format!("exclusive writer after fence drop: {name}"))?;
            drop(new_writer);
        }
        #[cfg(unix)]
        {
            let fence = Fence::lock_workers(&home).context("replacement check fence")?;
            fs::rename(home.join(JOB), home.join("old.lock"))?;
            File::create(home.join(JOB))?;
            assert!(fence.verify().is_err());
        }
        fs::remove_dir_all(home)?;
        Ok(())
    }

    #[test]
    fn runtime_inventory_failure_is_distinct_from_a_lost_worker_fence() -> Result<()> {
        let home = crate::upgrade::stage::fixtures::temp("writer-continuity");
        let fence = Fence::lock_workers(&home)?;
        fence.verify()?;
        let sessions = home.join("cutex-sessions.json");
        fs::write(&sessions, "broken")?;
        assert!(fence.verify().unwrap_err().is::<ContinuityFailure>());
        fence.verify_workers()?;
        let path = home.join(JOB);
        fs::create_dir_all(path.parent().unwrap())?;
        File::create(path)?;
        assert!(fence.verify_workers().is_err());
        assert!(!fence.verify().unwrap_err().is::<ContinuityFailure>());
        assert_eq!(fs::read_to_string(sessions)?, "broken");
        drop(fence);
        fs::remove_dir_all(home)?;
        Ok(())
    }

    #[test]
    fn new_work_after_initial_probe_is_blocking() -> Result<()> {
        let home = crate::upgrade::stage::fixtures::temp("writer-jobs");
        let jobs = home.join("runtime/job-service/v1/state.json");
        fs::create_dir_all(jobs.parent().unwrap())?;
        fs::write(&jobs, br#"{"jobs":{}}"#)?;
        let fence = Fence::lock_workers(&home)?;
        fs::write(&jobs, br#"{"jobs":{"test":{"launchPending":true}}}"#)?;
        assert_eq!(busy(&home)?, Some("localJob"));
        assert!(fence.verify().is_err());
        fs::write(&jobs, br#"{"jobs":{}}"#)?;
        let path = home.join("external-subagents/v1.sqlite3");
        fs::create_dir_all(path.parent().unwrap())?;
        let db = rusqlite::Connection::open(&path)?;
        db.execute_batch("CREATE TABLE attempts(state TEXT); INSERT INTO attempts VALUES('running')")?;
        assert_eq!(busy(&home)?, Some("externalSubagent"));
        assert!(fence.verify().is_err());
        db.execute_batch("UPDATE attempts SET state='completed'")?;
        drop(db);
        fence.verify()?;
        let path = home.join("services/state.json");
        fs::create_dir_all(path.parent().unwrap())?;
        fs::write(&path, serde_json::to_vec(&serde_json::json!({"worker":{"health":"reachable","pid":std::process::id()}}))?)?;
        assert!(fence.verify().is_err());
        drop(fence);
        fs::remove_dir_all(home)?;
        Ok(())
    }
}

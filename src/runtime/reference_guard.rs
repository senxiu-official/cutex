//! Cross-process fence between runtime reference publication/use and pruning.
//!
//! Reference users acquire shared access BEFORE reading a deployment/manifest
//! and retain it through binding publication or spawn. Pruning takes the upgrade
//! operation lock, then exclusive access, then any session-store lock. Never
//! wait for this fence while holding a session-store/controller lock.
//!
//! Shared access is reentrant on one thread, including when an exclusive waiter
//! is queued. Guards are deliberately !Send: nesting belongs to that thread.
use std::cell::RefCell;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::rc::{Rc, Weak};
use std::time::{Duration, Instant};

use anyhow::{ensure, Context};
use crate::platform::lock_accounting::checked_operation;

const LOCK_FILE: &str = "runtime-reference.lock";
const ACP_CLAIMS: &str = "runtime-reference-acp-claims";
const EXCLUSIVE_WAIT: Duration = Duration::from_secs(5);
const EXCLUSIVE_RETRY: Duration = Duration::from_millis(20);

#[derive(Debug)]
pub(crate) struct RuntimeReferenceBusy;

impl std::fmt::Display for RuntimeReferenceBusy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("runtime reference busy; retry when the runtime operation finishes")
    }
}

impl std::error::Error for RuntimeReferenceBusy {}

struct AcpReferenceClaim(PathBuf);

impl Drop for AcpReferenceClaim {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_file(&self.0) {
            eprintln!("ACP runtime reference release failed: {error}");
        }
    }
}

/// Downgrade every nested permit on this thread from a file lock to a
/// process-owned claim, including permits at higher-level lifecycle entry points.
pub(super) fn reserve_acp_lifecycle() -> anyhow::Result<SharedGuard> {
    reserve_acp_lifecycle_at(&lock_path()?)
}

fn reserve_acp_lifecycle_at(lock_path: &Path) -> anyhow::Result<SharedGuard> {
    let lease = acquire_at(lock_path, Mode::Shared)?;
    convert_to_acp_claim(lock_path, &lease)?;
    Ok(SharedGuard { _lease: lease })
}

#[cfg(test)]
pub(crate) fn reserve_test_acp_reference() -> anyhow::Result<SharedGuard> {
    reserve_acp_lifecycle()
}

/// Keep an inherited reference permit through an ACP reconnect or stop,
/// while releasing its OS lock before the RPC.
pub fn convert_held_acp_lifecycle() -> anyhow::Result<()> {
    if HELD.with(|slots| slots.borrow().values().all(|lease| lease.strong_count() == 0)) {
        return Ok(());
    }
    let lock_path = lock_path()?;
    if let Some(lease) = held_at(&canonical_key(&lock_path)?) {
        ensure!(lease.mode == Mode::Shared, "ACP lifecycle cannot run under a prune permit");
        convert_to_acp_claim(&lock_path, &lease)?;
    }
    Ok(())
}

fn convert_to_acp_claim(lock_path: &Path, lease: &Lease) -> anyhow::Result<()> {
    let mut backing = lease.backing.borrow_mut();
    if matches!(*backing, LeaseBacking::File { .. }) {
        let claim = publish_acp_claim(lock_path)?;
        // Publishing while the shared file lock is held makes the handoff
        // atomic with respect to exclusive admission. Assignment drops the file.
        *backing = LeaseBacking::AcpClaim { _claim: claim };
    }
    Ok(())
}

fn publish_acp_claim(lock_path: &Path) -> anyhow::Result<AcpReferenceClaim> {
    let parent = lock_path.parent().context("runtime reference lock has no parent")?;
    let claims = parent.join(ACP_CLAIMS);
    crate::profiles::materialize::create_private_dir_all(&claims)?;
    let pid = std::process::id();
    let started = crate::platform::process::process_started_at(pid)?;
    // All the evidence is in the unique filename. A single create publishes
    // the claim with no file contents to write or sync while holding the gate.
    let claim = claims.join(format!(
        "{pid}_{}_{}_{}",
        started.timestamp(),
        started.timestamp_subsec_nanos(),
        uuid::Uuid::new_v4(),
    ));
    OpenOptions::new().write(true).create_new(true).open(&claim)
        .context("publish ACP runtime reference")?;
    Ok(AcpReferenceClaim(claim))
}

fn acp_claim_entries(lock_path: &Path) -> std::io::Result<Option<std::fs::ReadDir>> {
    let claims = lock_path.with_file_name(ACP_CLAIMS);
    match std::fs::read_dir(claims) {
        Ok(entries) => Ok(Some(entries)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn acp_claim_owner(name: &std::ffi::OsStr) -> Option<(u32, chrono::DateTime<chrono::Utc>)> {
    let mut fields = name.to_str()?.splitn(4, '_');
    let pid = fields.next()?.parse().ok()?;
    let seconds = fields.next()?.parse().ok()?;
    let nanos = fields.next()?.parse().ok()?;
    uuid::Uuid::parse_str(fields.next()?).ok()?;
    Some((pid, chrono::DateTime::from_timestamp(seconds, nanos)?))
}

fn reap_dead_acp_claims(lock_path: &Path) -> anyhow::Result<()> {
    use crate::platform::process::{process_is_running, process_started_at};
    use std::io::ErrorKind;
    for entry in acp_claim_entries(lock_path)?.into_iter().flatten() {
        let entry = entry?;
        let Some((pid, started)) = acp_claim_owner(&entry.file_name()) else {
            eprintln!("ignoring unrecognized ACP runtime reference entry: {}", entry.path().display());
            continue;
        };
        let dead = !process_is_running(pid)
            || process_started_at(pid).is_ok_and(|at| at != started);
        if dead {
            match std::fs::remove_file(entry.path()) {
                Ok(()) => (),
                Err(error) if error.kind() == ErrorKind::NotFound => (),
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Shared,
    Exclusive,
}

struct Lease {
    backing: RefCell<LeaseBacking>,
    mode: Mode,
}

enum LeaseBacking {
    File { _file: File },
    AcpClaim { _claim: AcpReferenceClaim },
}

impl Drop for LeaseBacking {
    fn drop(&mut self) {
        if let Self::File { _file } = self {
            let _ = fs2::FileExt::unlock(_file);
        }
    }
}

thread_local! {
    static HELD: RefCell<HashMap<PathBuf, Weak<Lease>>> = RefCell::new(HashMap::new());
}

/// Shared runtime-reference permit. The last nested guard releases the backing,
/// even when guards are dropped in a different order from acquisition.
#[must_use]
pub struct SharedGuard {
    _lease: Rc<Lease>,
}

/// Exclusive prune permit. Not reentrant; shared-to-exclusive upgrades fail.
#[must_use]
pub struct ExclusiveGuard {
    _lease: Rc<Lease>,
}

fn lock_path() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join(LOCK_FILE))
}

fn acquire_at(path: &Path, mode: Mode) -> anyhow::Result<Rc<Lease>> {
    acquire_at_inner(path, mode, false)?.context("runtime reference lock unavailable")
}

fn canonical_key(path: &Path) -> anyhow::Result<PathBuf> {
    let parent = path.parent().context("runtime reference lock has no parent")?;
    Ok(parent.canonicalize()?.join(path.file_name().context("missing lock filename")?))
}

fn held_at(key: &Path) -> Option<Rc<Lease>> {
    HELD.with(|slots| slots.borrow().get(key).and_then(Weak::upgrade))
}

fn open_reference_file(path: &Path) -> anyhow::Result<File> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .context("open runtime reference lock")
}

/// Materialize the stable lock file before taking filesystem reference evidence.
pub(crate) fn ensure_lock_file() -> anyhow::Result<()> {
    let path = lock_path()?;
    std::fs::create_dir_all(path.parent().context("runtime reference lock has no parent")?)?;
    drop(open_reference_file(&path)?);
    Ok(())
}

fn acquire_at_inner(
    path: &Path,
    mode: Mode,
    nonblocking: bool,
) -> anyhow::Result<Option<Rc<Lease>>> {
    let parent = path
        .parent()
        .context("runtime reference lock has no parent")?;
    std::fs::create_dir_all(parent).context("create runtime reference lock directory")?;
    // Resolve aliases before looking up nesting (notably Windows verbatim paths).
    let key = canonical_key(path)?;
    if let Some(held) = held_at(&key) {
        ensure!(
            held.mode == Mode::Shared && mode == Mode::Shared,
            "runtime reference lock cannot be upgraded or nested exclusively"
        );
        return Ok(Some(held));
    }
    let file = open_reference_file(&key)?;
    let locked = match mode {
        Mode::Shared => fs2::FileExt::lock_shared(&file),
        Mode::Exclusive if nonblocking => fs2::FileExt::try_lock_exclusive(&file),
        Mode::Exclusive => fs2::FileExt::lock_exclusive(&file),
    };
    if nonblocking
        && locked.as_ref().is_err_and(|error| {
            error.kind() == std::io::ErrorKind::WouldBlock
                || error.raw_os_error() == fs2::lock_contended_error().raw_os_error()
        })
    {
        return Ok(None);
    }
    locked.context("acquire runtime reference lock")?;
    let lease = Rc::new(Lease { backing: RefCell::new(LeaseBacking::File { _file: file }), mode });
    HELD.with(|slots| {
        let mut slots = slots.borrow_mut();
        slots.retain(|_, lease| lease.strong_count() > 0);
        slots.insert(key, Rc::downgrade(&lease));
    });
    Ok(Some(lease))
}

pub fn acquire_shared() -> anyhow::Result<SharedGuard> {
    Ok(SharedGuard {
        _lease: acquire_at(&lock_path()?, Mode::Shared)?,
    })
}

/// Serialize final reference revalidation and directory isolation against all
/// cooperating reference users. The caller must not already hold shared access.
pub fn acquire_exclusive() -> anyhow::Result<ExclusiveGuard> {
    exclusive_until(&lock_path()?, Instant::now() + EXCLUSIVE_WAIT)
}

fn exclusive_until(path: &Path, deadline: Instant) -> anyhow::Result<ExclusiveGuard> {
    loop {
        if let Some(guard) = exclusive_at(path)? {
            return Ok(guard);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(RuntimeReferenceBusy.into());
        }
        checked_operation!(RetrySleep, std::thread::sleep(EXCLUSIVE_RETRY.min(remaining)));
    }
}

/// Nonblocking exclusive admission for a bounded runtime inspection.
pub fn try_exclusive() -> anyhow::Result<Option<ExclusiveGuard>> {
    exclusive_at(&lock_path()?)
}

fn exclusive_at(path: &Path) -> anyhow::Result<Option<ExclusiveGuard>> {
    reap_dead_acp_claims(path)?;
    let Some(lease) = acquire_at_inner(path, Mode::Exclusive, true)? else {
        return Ok(None);
    };
    // A publisher needs the shared file lock to add an entry. Inspect names
    // only here; process probes, logging and removal run before admission.
    for entry in acp_claim_entries(path)?.into_iter().flatten() {
        if acp_claim_owner(&entry?.file_name()).is_some() {
            return Ok(None);
        }
    }
    Ok(Some(ExclusiveGuard { _lease: lease }))
}

/// Short spelling for the prune entry point.
pub fn exclusive() -> anyhow::Result<ExclusiveGuard> {
    acquire_exclusive()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    struct Fixture(PathBuf);
    impl Fixture {
        fn path(&self) -> &Path {
            &self.0
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    fn fixture() -> Fixture {
        let root = std::env::temp_dir().join(format!("cutex-reference-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        Fixture(root)
    }

    fn wait_file(path: &Path) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !path.exists() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {}",
                path.display()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn nested_shared_keeps_lease_until_last_guard_and_does_not_wait_for_writer() {
        let dir = fixture();
        let path = dir.path().join(LOCK_FILE);
        let first = acquire_at(&path, Mode::Shared).unwrap();
        let (tx, rx) = mpsc::channel();
        let other = path.clone();
        let writer = std::thread::spawn(move || {
            tx.send(false).unwrap();
            let _exclusive = acquire_at(&other, Mode::Exclusive).unwrap();
            tx.send(true).unwrap();
        });
        assert!(!rx.recv_timeout(Duration::from_secs(5)).unwrap());
        let nested = acquire_at(&dir.path().join(".").join(LOCK_FILE), Mode::Shared).unwrap();
        assert!(Rc::ptr_eq(&first, &nested));
        drop(first);
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
        drop(nested);
        assert!(rx.recv_timeout(Duration::from_secs(5)).unwrap());
        writer.join().unwrap();
    }

    #[test]
    fn rejects_lock_upgrades_and_exclusive_recursion_without_waiting() {
        let dir = fixture();
        let path = dir.path().join(LOCK_FILE);
        let shared = acquire_at(&path, Mode::Shared).unwrap();
        assert!(acquire_at(&path, Mode::Exclusive).is_err());
        drop(shared);
        let exclusive = acquire_at(&path, Mode::Exclusive).unwrap();
        assert!(acquire_at(&path, Mode::Exclusive).is_err());
        assert!(acquire_at(&path, Mode::Shared).is_err());
        drop(exclusive);
        assert!(acquire_at(&path, Mode::Shared).is_ok());
    }

    #[test]
    fn shared_users_overlap_and_independent_paths_do_not_share_leases() {
        let dir = fixture();
        let path = dir.path().join(LOCK_FILE);
        let shared = acquire_at(&path, Mode::Shared).unwrap();
        let other = path.clone();
        std::thread::spawn(move || {
            let _shared = acquire_at(&other, Mode::Shared).unwrap();
        })
        .join()
        .unwrap();
        let _exclusive = acquire_at(&dir.path().join("other.lock"), Mode::Exclusive).unwrap();
        drop(shared);
    }

    // Spawn this exact test in a separate process. No HOME mutation or live ports.
    #[test]
    fn child_lock_process() {
        let Some(root) = std::env::var_os("CUTEX_REFERENCE_GUARD_TEST_ROOT") else {
            return;
        };
        let root = PathBuf::from(root);
        if std::env::var_os("CUTEX_REFERENCE_GUARD_TEST_ACP").is_some() {
            let _claim = reserve_acp_lifecycle_at(&root.join(LOCK_FILE)).unwrap();
            std::fs::write(root.join("acquired"), b"ready").unwrap();
            wait_file(&root.join("exit"));
            std::process::exit(23);
        }
        let mode = if std::env::var_os("CUTEX_REFERENCE_GUARD_TEST_EXCLUSIVE").is_some() {
            Mode::Exclusive
        } else {
            Mode::Shared
        };
        std::fs::write(root.join("attempting"), b"ready").unwrap();
        let _lease = acquire_at(&root.join(LOCK_FILE), mode).unwrap();
        std::fs::write(root.join("acquired"), b"ready").unwrap();
    }

    fn child(root: &Path, exclusive: bool) -> std::process::Child {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "runtime::reference_guard::tests::child_lock_process",
                "--nocapture",
            ])
            .env("CUTEX_REFERENCE_GUARD_TEST_ROOT", root)
            .env_remove("CUTEX_REFERENCE_GUARD_TEST_EXCLUSIVE");
        if exclusive {
            command.env("CUTEX_REFERENCE_GUARD_TEST_EXCLUSIVE", "1");
        }
        command.spawn().unwrap()
    }

    #[test]
    fn cross_process_shared_blocks_exclusive_and_exclusive_blocks_shared() {
        for parent_mode in [Mode::Shared, Mode::Exclusive] {
            let dir = fixture();
            let permit = acquire_at(&dir.path().join(LOCK_FILE), parent_mode).unwrap();
            let mut child = child(dir.path(), parent_mode == Mode::Shared);
            wait_file(&dir.path().join("attempting"));
            std::thread::sleep(Duration::from_millis(50));
            assert!(!dir.path().join("acquired").exists());
            drop(permit);
            wait_file(&dir.path().join("acquired"));
            assert!(child.wait().unwrap().success());
        }
    }

    #[test]
    fn nested_acp_reservation_releases_file_lock_but_defers_prune() {
        let dir = fixture();
        let path = dir.path().join(LOCK_FILE);
        let outer = acquire_at(&path, Mode::Shared).unwrap();
        let acp = reserve_acp_lifecycle_at(&path).unwrap();
        drop(acp);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let probe = acquire_at_inner(&path, Mode::Exclusive, true).unwrap();
                assert!(probe.is_some(), "an outer reference retained the OS lock");
                drop(probe);
                assert!(exclusive_at(&path).unwrap().is_none());
            }).join().unwrap();
        });
        drop(outer);
        assert!(exclusive_at(&path).unwrap().is_some());
    }

    #[test]
    fn dead_acp_reservation_is_reaped_before_exclusive_admission() {
        let dir = fixture();
        let root = dir.path();
        let path = root.join(LOCK_FILE);
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "runtime::reference_guard::tests::child_lock_process", "--nocapture"])
            .env("CUTEX_REFERENCE_GUARD_TEST_ROOT", root)
            .env("CUTEX_REFERENCE_GUARD_TEST_ACP", "1")
            .spawn().unwrap();
        wait_file(&root.join("acquired"));
        assert!(acquire_at_inner(&path, Mode::Exclusive, true).unwrap().is_some());
        assert!(exclusive_at(&path).unwrap().is_none());
        std::fs::write(root.join("exit"), b"exit").unwrap();
        assert_eq!(child.wait().unwrap().code(), Some(23));
        assert!(exclusive_at(&path).unwrap().is_some());
        assert!(acp_claim_entries(&path).unwrap().unwrap().next().is_none());
    }

    #[test]
    fn unknown_acp_claim_name_does_not_refuse_or_remove_the_file() {
        let dir = fixture();
        let path = dir.path().join(LOCK_FILE);
        let claims = dir.path().join(ACP_CLAIMS);
        std::fs::create_dir(&claims).unwrap();
        let stray = claims.join("unexpected-file");
        std::fs::write(&stray, b"keep").unwrap();
        assert!(exclusive_at(&path).unwrap().is_some());
        assert_eq!(std::fs::read(stray).unwrap(), b"keep");
    }

    #[test]
    fn exclusive_reference_deadline_covers_the_file_lock_and_acp_claim() {
        let dir = fixture();
        let path = dir.path().join(LOCK_FILE);
        let shared = acquire_at(&path, Mode::Shared).unwrap();
        let check = || std::thread::scope(|scope| {
            scope.spawn(|| {
                let start = Instant::now();
                let result = exclusive_until(&path, start + Duration::from_millis(30));
                assert!(result.err().unwrap().to_string().contains("runtime reference busy"));
                assert!(start.elapsed() < Duration::from_secs(2));
            }).join().unwrap();
        });
        check();
        let acp = reserve_acp_lifecycle_at(&path).unwrap();
        check();
        drop((acp, shared));
        assert!(exclusive_at(&path).unwrap().is_some());
    }
}

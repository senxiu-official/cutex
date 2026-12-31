//! Account cleanup excludes new admissions across daemon and launcher processes.
//! The OS releases the locks when a process exits. Lock files carry no state.

use std::{
    collections::BTreeSet,
    fs::{File, OpenOptions},
    path::Path,
};

use fs2::FileExt;
use sha2::{Digest, Sha256};

#[derive(Debug)]
pub struct Busy;

impl std::fmt::Display for Busy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("account cleanup is in progress or an admission is already being committed")
    }
}

impl std::error::Error for Busy {}

pub struct CleanupLock {
    account_id: String,
    _file: File,
}

impl CleanupLock {
    pub(crate) fn covers(&self, id: &str) -> bool {
        self.account_id == id
    }
}

pub struct Admission {
    _files: Vec<File>,
}

fn acquire(home: &Path, id: &str, exclusive: bool) -> anyhow::Result<File> {
    let directory = home.join("runtime/account-cleanup-admission");
    if !directory.try_exists()? {
        super::lifecycle::create_private_dir_all(&directory)?;
    }
    let key = format!("{:x}.lock", Sha256::digest(id));
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join(key))?;
    let result = if exclusive {
        FileExt::try_lock_exclusive(&file)
    } else {
        FileExt::try_lock_shared(&file)
    };
    match result {
        Ok(()) => Ok(file),
        Err(error) if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() => {
            Err(Busy.into())
        }
        Err(error) => Err(error.into()),
    }
}

pub fn begin(id: &str) -> anyhow::Result<CleanupLock> {
    Ok(CleanupLock {
        account_id: id.to_owned(),
        _file: acquire(&crate::config::paths::config_dir()?, id, true)?,
    })
}

pub fn admit(ids: impl IntoIterator<Item = String>) -> anyhow::Result<Admission> {
    let ids: BTreeSet<_> = ids.into_iter().filter(|id| !id.is_empty()).collect();
    if ids.is_empty() {
        return Ok(Admission { _files: Vec::new() });
    }
    let home = crate::config::paths::config_dir()?;
    let files = ids
        .iter()
        .map(|id| acquire(&home, id, false))
        .collect::<anyhow::Result<_>>()?;
    Ok(Admission { _files: files })
}

pub fn admit_profile(reference: &str) -> anyhow::Result<Admission> {
    admit(crate::profiles::identity::id_for_reference(reference))
}

pub fn admit_session(session: &str) -> anyhow::Result<Admission> {
    let row = crate::session::store::shared_session_row(session)?;
    admit(row.iter().flat_map(|row| account_ids(row)))
}

pub fn admit_record(
    record: &crate::session::model::CutexSessionRecord,
) -> anyhow::Result<Admission> {
    admit(account_ids(record))
}

pub(crate) fn admit_new_bindings<'a>(
    changes: impl IntoIterator<
        Item = (
            Option<&'a crate::session::model::CutexSessionRecord>,
            &'a crate::session::model::CutexSessionRecord,
        ),
    >,
) -> anyhow::Result<Admission> {
    let ids = changes.into_iter().flat_map(|(before, after)| {
        let previous: BTreeSet<_> = before.into_iter().flat_map(account_ids).collect();
        account_ids(after).filter(move |id| !previous.contains(id))
    });
    admit(ids)
}

fn account_ids(row: &crate::session::model::CutexSessionRecord) -> impl Iterator<Item = String> {
    let configured = row
        .workflow_profile_id()
        .cloned()
        .or_else(|| {
            row.profile_binding
                .as_ref()
                .map(|binding| binding.profile_id.clone())
        })
        .or_else(|| {
            row.profile
                .as_deref()
                .and_then(crate::profiles::identity::id_for_reference)
        });
    let launched = row.app_server_runtime.as_ref().and_then(|binding| {
        binding.launched_profile_id.clone().or_else(|| {
            binding
                .launched_profile
                .as_deref()
                .and_then(crate::profiles::identity::id_for_reference)
        })
    });
    configured.into_iter().chain(launched)
}

pub fn admission_error(
    error: anyhow::Error,
) -> crate::management::v2::user_input::UserInputExecutionError {
    let busy = error.is::<Busy>();
    crate::management::v2::user_input::UserInputExecutionError {
        stage: "route".into(),
        code: if busy {
            "profile_cleanup_in_progress"
        } else {
            "event_persistence_unavailable"
        }
        .into(),
        message: error.to_string(),
        retryable: true,
        details: serde_json::json!({}),
        outcome_unknown: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        process::{Command, Stdio},
        time::{Duration, Instant},
    };

    #[test]
    fn cleanup_excludes_admissions_only_for_its_account() {
        let dir = crate::profiles::lifecycle::tests::TestHome::new();
        let pending_admission = acquire(dir.root(), "first", false).unwrap();
        assert!(
            acquire(dir.root(), "first", true)
                .err()
                .unwrap()
                .is::<Busy>()
        );
        drop(pending_admission);

        let cleanup = acquire(dir.root(), "first", true).unwrap();
        assert!(
            acquire(dir.root(), "first", false)
                .err()
                .unwrap()
                .is::<Busy>()
        );
        assert!(acquire(dir.root(), "second", false).is_ok());
        drop(cleanup);
        assert!(acquire(dir.root(), "first", false).is_ok());
    }

    #[test]
    #[ignore = "child process for an abrupt owner cleanup exit"]
    fn cleanup_child() {
        let path =
            std::path::PathBuf::from(crate::config::env::var_os("CUTEX_CLEANUP_LOCK_TEST_ROOT").unwrap());
        let _cleanup = acquire(&path, "account", true).unwrap();
        std::fs::write(path.join("ready"), "locked").unwrap();
        loop {
            std::thread::park();
        }
    }

    #[test]
    fn dying_cleanup_process_leaves_a_reacquirable_account_lock() {
        let dir = crate::profiles::lifecycle::tests::TestHome::new();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "profiles::cleanup_admission::tests::cleanup_child",
            ])
            .env_remove("TETHYS_UNE_CLEANUP_LOCK_TEST_ROOT")
            .env("CUTEX_CLEANUP_LOCK_TEST_ROOT", dir.root())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(12);
        while !dir.root().join("ready").exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let blocked = acquire(dir.root(), "account", false)
            .err()
            .is_some_and(|error| error.is::<Busy>());
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(blocked, "child did not acquire the account lock");
        assert!(acquire(dir.root(), "account", true).is_ok());
    }
}

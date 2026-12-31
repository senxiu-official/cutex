use crate::platform::lock_accounting::checked_operation;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read},
    path::{Path, PathBuf},
};

use anyhow::{ensure, Context};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::{config::atomic::write_private_pretty_json_atomic, session::model::CutexSessionRecord};

use super::{
    archive_transfer::{self as transfer, Manifest},
    storage_cleanup_fs::{self as files, Entry},
};

pub(super) mod uuid_text {
    use serde::{de, Deserialize, Deserializer, Serializer};
    use uuid::Uuid;

    pub fn serialize<S: Serializer>(value: &Uuid, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&value.to_string())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Uuid, D::Error> {
        Uuid::parse_str(&String::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}
pub(super) const STATE: &str = "runtime/archive-migration";
const MAX_RECORD: u64 = 4 * 1024 * 1024;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Location {
    pub path: PathBuf,
    pub(super) identity: (u64, u64),
}

impl Location {
    pub(super) fn bind(home: &Path, path: &Path) -> anyhow::Result<Self> {
        let path = super::archive_location::validate(home, path, false)?;
        let identity = files::archive_directory_identity(&path)?;
        Ok(Self { path, identity })
    }

    pub(super) fn pin(&self) -> anyhow::Result<files::ArchiveDirectoryPin> {
        let pin =
            files::pin_archive_directory(&self.path).context("archive location unavailable")?;
        ensure!(
            pin.identity == self.identity,
            "archive location unavailable: physical directory changed"
        );
        Ok(pin)
    }

    pub(super) fn verify(&self) -> anyhow::Result<()> {
        self.pin()?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Side {
    Archive,
    NativePendingCleanup,
    Native,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Record {
    #[serde(with = "uuid_text")]
    pub job: uuid::Uuid,
    pub session_id: String,
    pub revision: u64,
    pub source_home: PathBuf,
    pub location: Location,
    pub manifest: Manifest,
    pub manifest_hash: String,
    pub source_entry: Entry,
    pub archive_entry: Entry,
    pub side: Side,
}

impl Record {
    pub(super) fn destination(&self) -> PathBuf {
        archive_path(self.job, &self.session_id, "rollout.jsonl")
    }

    pub(super) fn verify(&self, session: &CutexSessionRecord) -> anyhow::Result<()> {
        self.verify_session(session)?;
        self.location.verify()
    }

    fn verify_session(&self, session: &CutexSessionRecord) -> anyhow::Result<()> {
        ensure!(
            self.session_id == session.cutex_session_id
                && session.is_retired()
                && session
                    .explicit_launch
                    .as_ref()
                    .is_some_and(|contract| contract.native_home == self.source_home),
            "archive session binding changed"
        );
        ensure!(
            self.manifest.hash()? == self.manifest_hash,
            "archive manifest hash changed"
        );
        Ok(())
    }
}

pub(super) fn archive_path(job: uuid::Uuid, id: &str, name: &str) -> PathBuf {
    Path::new(".cutex")
        .join("archive-history")
        .join(job.to_string())
        .join(key(id))
        .join(name)
}

fn key(id: &str) -> String {
    crate::role_revision::sha256_bytes(id.as_bytes())
        .as_str()
        .to_owned()
}

pub(super) fn read<T: DeserializeOwned>(path: &Path) -> anyhow::Result<Option<T>> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut bytes = Vec::new();
    file.take(MAX_RECORD + 1).read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= MAX_RECORD,
        "archive record exceeds budget"
    );
    Ok(Some(
        serde_json::from_slice(&bytes).context("invalid archive record")?,
    ))
}

pub(super) fn write<T: Serialize>(path: &Path, value: &T) -> anyhow::Result<()> {
    let parent = path.parent().context("archive state has no parent")?;
    crate::management::client_tokens::ensure_private_dir(parent)?;
    write_private_pretty_json_atomic(path, value, "archive migration record")
}

fn record_path(home: &Path, id: &str) -> PathBuf {
    home.join(STATE)
        .join("locations")
        .join(format!("{}.json", key(id)))
}

pub(super) fn record(home: &Path, id: &str) -> anyhow::Result<Option<Record>> {
    read(&record_path(home, id))
}

pub(super) fn archived_bytes(home: &Path) -> anyhow::Result<u64> {
    let entries = match fs::read_dir(home.join(STATE).join("locations")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let mut bytes = 0u64;
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_file() && path.extension().is_some_and(|ext| ext == "json") {
            match read::<Record>(&path) {
                Ok(Some(record)) if record.side == Side::Archive => {
                    bytes = bytes.saturating_add(record.manifest.bytes);
                }
                Ok(_) => {}
                Err(error) => eprintln!(
                    "archive storage totals skipped an invalid location record: {error:#}"
                ),
            }
        }
    }
    Ok(bytes)
}

pub(super) fn save(home: &Path, value: &Record) -> anyhow::Result<()> {
    write(&record_path(home, &value.session_id), value)
}

fn auto_revision_path(home: &Path, id: &str) -> PathBuf {
    home.join(STATE)
        .join("auto-revisions")
        .join(format!("{}.json", key(id)))
}

pub(super) fn auto_revision(home: &Path, id: &str) -> anyhow::Result<Option<u64>> {
    read(&auto_revision_path(home, id))
}

pub(super) fn remember_auto_revision(home: &Path, id: &str, revision: u64) -> anyhow::Result<()> {
    if auto_revision(home, id)?.is_none_or(|saved| saved < revision) {
        write(&auto_revision_path(home, id), &revision)?;
    }
    Ok(())
}

fn open_lock(path: &Path) -> anyhow::Result<File> {
    let parent = path.parent().context("archive lock has no parent")?;
    crate::management::client_tokens::ensure_private_dir(parent)?;
    let mut options = OpenOptions::new();
    options.create(true).truncate(false).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(path)?;
    Ok(file)
}

pub(super) fn lock(path: &Path) -> anyhow::Result<File> {
    let file = open_lock(path)?;
    fs2::FileExt::try_lock_exclusive(&file).context("archive migration is busy")?;
    Ok(file)
}

pub(super) fn lock_wait(path: &Path) -> anyhow::Result<File> {
    let file = open_lock(path)?;
    fs2::FileExt::lock_exclusive(&file)?;
    Ok(file)
}

pub(super) fn session_lock(home: &Path, id: &str) -> anyhow::Result<File> {
    lock(
        &home
            .join(STATE)
            .join("locks")
            .join(format!("{}.lock", key(id))),
    )
}

/// Keep the lease alive until the isolated Native app-server has stopped.
pub struct ArchiveReaderHome {
    path: PathBuf,
    lease: Option<File>,
}

impl ArchiveReaderHome {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for ArchiveReaderHome {
    fn drop(&mut self) {
        drop(self.lease.take());
        let Some(root) = self.path.parent() else {
            return;
        };
        if let Err(error) = retire_reader_home(root, &self.path) {
            eprintln!(
                "archive reader cleanup for {}: {error:#}",
                self.path.display()
            );
        }
    }
}

fn remove_reader_home(path: &Path) -> anyhow::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            ensure!(
                meta.is_dir() && !super::archive_location::linked(&meta),
                "archive reader home is not a private directory"
            );
            match checked_operation!(BulkDelete, fs::remove_dir_all(path)) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error.into()),
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn reader_root(home: &Path) -> PathBuf {
    home.join("runtime").join("archive-readers")
}

fn validate_reader_root(root: &Path) -> anyhow::Result<bool> {
    match fs::symlink_metadata(root) {
        Ok(meta) => {
            ensure!(
                meta.is_dir() && !super::archive_location::linked(&meta),
                "archive readers root is not a private directory"
            );
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn create_reader_home(root: &Path) -> anyhow::Result<ArchiveReaderHome> {
    validate_reader_root(root)?;
    let path = root.join(uuid::Uuid::new_v4().to_string());
    let admission_path = root.join(".admission.lock");
    let lease_path = path.join(".lease");
    let lease = {
        let _admission = lock_wait(&admission_path)?;
        fs::create_dir(&path)?;
        lock(&lease_path)
    };
    let mut scratch = ArchiveReaderHome { path, lease: None };
    scratch.lease = Some(lease?);
    Ok(scratch)
}

pub(crate) fn sweep_reader_homes() -> anyhow::Result<()> {
    sweep_reader_homes_at(&reader_root(&crate::config::paths::config_dir()?))
}

fn sweep_reader_homes_at(root: &Path) -> anyhow::Result<()> {
    if !validate_reader_root(root)? {
        return Ok(());
    }
    for entry in checked_operation!(DirectoryScan, fs::read_dir(root))? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let path = entry.path();
        let result = if name.strip_prefix(RETIRED_READER).is_some_and(reader_id) {
            remove_reader_home(&path)
        } else if reader_id(name) {
            retire_reader_home(root, &path)
        } else {
            continue;
        };
        if let Err(error) = result {
            eprintln!(
                "archive reader startup cleanup for {}: {error:#}",
                path.display()
            );
        }
    }
    Ok(())
}

const RETIRED_READER: &str = ".retired-";

fn reader_id(name: &str) -> bool {
    uuid::Uuid::parse_str(name).is_ok_and(|id| id.to_string() == name)
}

fn reader_lease(path: &Path) -> anyhow::Result<Option<File>> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() && !super::archive_location::linked(&meta) => {
            match OpenOptions::new().read(true).write(true).open(path) {
                Ok(file) => Ok(Some(file)),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(error.into()),
            }
        }
        Ok(_) => anyhow::bail!("invalid archive reader lease"),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn retire_reader_home(root: &Path, path: &Path) -> anyhow::Result<()> {
    if !validate_reader_root(path)? {
        return Ok(());
    }
    let lease_path = path.join(".lease");
    let lease = reader_lease(&lease_path)?;
    let retired = root.join(format!("{RETIRED_READER}{}", uuid::Uuid::new_v4()));
    let admission_path = root.join(".admission.lock");
    {
        let _admission = lock_wait(&admission_path)?;
        if let Some(lease) = lease {
            match fs2::FileExt::try_lock_exclusive(&lease) {
                Ok(()) => {}
                Err(error) if crate::platform::file_lock::lock_contended(&error) => return Ok(()),
                Err(error) => return Err(error.into()),
            }
            drop(lease);
        } else {
            // A creator can be between mkdir and lease creation at scan time.
            // Leave a newly published lease to the next sweep.
            match fs::symlink_metadata(&lease_path) {
                Ok(_) => return Ok(()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        match fs::rename(path, &retired) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        }
    }
    remove_reader_home(&retired)
}

pub fn open_reader(session: &CutexSessionRecord) -> anyhow::Result<Option<ArchiveReaderHome>> {
    if !session.is_retired() {
        return Ok(None);
    }
    let home = crate::config::paths::config_dir()?;
    if record(&home, &session.cutex_session_id)?.is_none_or(|value| value.side != Side::Archive) {
        return Ok(None);
    }
    let scratch = create_reader_home(&reader_root(&home))?;
    Ok(stage_reader_at(&home, session, scratch.path())?.then_some(scratch))
}

pub(super) fn stage_reader_at(
    home: &Path,
    session: &CutexSessionRecord,
    reader_home: &Path,
) -> anyhow::Result<bool> {
    let Some(value) = record(home, &session.cutex_session_id)? else {
        return Ok(false);
    };
    if value.side != Side::Archive {
        return Ok(false);
    }
    let _session = session_lock(home, &session.cutex_session_id)?;
    let value =
        record(home, &session.cutex_session_id)?.context("archive location record changed")?;
    if value.side != Side::Archive {
        return Ok(false);
    }
    value.verify(session)?;
    let _location = value.location.pin()?;
    crate::management::client_tokens::ensure_private_dir(reader_home)?;
    let input = files::open_archive_rollout(&value.location.path, &value.destination())
        .context("archived history unavailable")?;
    let output = files::create_archive_file(reader_home, &value.manifest.relative_path)?;
    transfer::copy_for_reader(input, output, &value.manifest)?;
    Ok(true)
}

/// Pin an archive's placement through permanent deletion. For cold history,
/// the recovery directory receives the verified rollout and its location
/// record before the normal delete path can remove Native or session state.
pub struct ArchiveDeleteRecovery {
    _session_lock: File,
    saved: bool,
}

impl ArchiveDeleteRecovery {
    pub fn saved(&self) -> bool {
        self.saved
    }

    /// The same archive session lock from preparation still excludes a mover
    /// or restore. Remove only the archive file recorded by that migration.
    pub fn finish_project_delete(
        &self,
        session: &CutexSessionRecord,
        retained: &[PathBuf],
    ) -> anyhow::Result<()> {
        let home = crate::config::paths::config_dir()?;
        let id = &session.cutex_session_id;
        if let Some(value) = record(&home, id)? {
            value.verify_session(session)?;
            if value.side != Side::Native {
                ensure!(self.saved, "archived recovery copy was not verified");
                let _pin = value.location.pin()?;
                let path = value.destination();
                super::project_delete::ensure_record_storage_separate(
                    &value.location.path.join(&path),
                    retained,
                )?;
                transfer::remove_verified(
                    &value.location.path,
                    &path,
                    &value.manifest,
                    &value.archive_entry,
                )?;
            }
        }
        for path in [record_path(&home, id), auto_revision_path(&home, id)] {
            super::project_delete::ensure_record_storage_separate(&path, retained)?;
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }
}

pub fn check_project_delete_source(
    session: &CutexSessionRecord,
    retained: &[PathBuf],
) -> anyhow::Result<()> {
    super::archive_keeper::require_hot_for_delete(&crate::config::paths::config_dir()?, session)?;
    if let Some(value) = record(
        &crate::config::paths::config_dir()?,
        &session.cutex_session_id,
    )?
    .filter(|value| value.side != Side::Native)
    {
        super::project_delete::ensure_record_storage_separate(
            &value.location.path.join(value.destination()),
            retained,
        )?;
        value.verify(session)?;
    }
    Ok(())
}

pub(super) fn project_delete_inventory(
    session: &CutexSessionRecord,
) -> anyhow::Result<Option<(String, u64)>> {
    Ok(record(
        &crate::config::paths::config_dir()?,
        &session.cutex_session_id,
    )?
    .filter(|value| value.side != Side::Native)
    .map(|value| (value.manifest_hash, value.manifest.bytes)))
}

pub fn prepare_delete_recovery(
    session: &CutexSessionRecord,
    directory: &Path,
) -> anyhow::Result<Option<ArchiveDeleteRecovery>> {
    let home = crate::config::paths::config_dir()?;
    super::archive_keeper::require_hot_for_delete(&home, session)?;
    if !session.is_retired() || session.explicit_launch.is_none() {
        return Ok(None);
    }
    prepare_delete_recovery_at(&home, session, directory).map(Some)
}

pub(super) fn prepare_delete_recovery_at(
    home: &Path,
    session: &CutexSessionRecord,
    directory: &Path,
) -> anyhow::Result<ArchiveDeleteRecovery> {
    let id = &session.cutex_session_id;
    let session_lock = session_lock(home, id)?;
    let mut recovery = ArchiveDeleteRecovery {
        _session_lock: session_lock,
        saved: false,
    };
    let Some(value) = record(home, id)?.filter(|value| value.side != Side::Native) else {
        return Ok(recovery);
    };
    value.verify_session(session)?;
    let destination = directory.join("archive-history");
    crate::management::client_tokens::ensure_private_dir(&destination)?;
    let relative = &value.manifest.relative_path;
    // A project delete can be interrupted after the original copy is removed.
    // The session row stays until the callback completes all its effects.
    if let Some((digest, _)) = transfer::digest(&destination, relative)? {
        ensure!(digest == value.manifest, "existing recovery copy changed");
        recovery.saved = true;
        return Ok(recovery);
    }
    let stage = relative.with_file_name(".archive-recovery-staging");
    let (_location, from, from_path) = match value.side {
        Side::Archive => (
            Some(value.location.pin()?),
            &value.location.path,
            value.destination(),
        ),
        Side::NativePendingCleanup => (None, &value.source_home, relative.to_owned()),
        Side::Native => unreachable!("filtered Native records above"),
    };
    let entry = transfer::stage(from, &from_path, &destination, &stage, &value.manifest)?;
    transfer::publish(&destination, &stage, relative, &value.manifest, &entry)?;
    write(&destination.join("location.json"), &value)?;
    recovery.saved = true;
    Ok(recovery)
}

pub fn restore(session: &CutexSessionRecord) -> anyhow::Result<()> {
    let home = crate::config::paths::config_dir()?;
    restore_at(&home, session)
}

pub(super) fn restore_at(home: &Path, session: &CutexSessionRecord) -> anyhow::Result<()> {
    restore_managed_at(home, session)?;
    // A managed rollout removed from an otherwise intact keeper home is
    // expected to be absent until its authoritative copy is restored.
    super::archive_keeper::restore_at(home, session)
}

fn restore_managed_at(home: &Path, session: &CutexSessionRecord) -> anyhow::Result<()> {
    let id = &session.cutex_session_id;
    if record(home, id)?.is_none_or(|record| record.side == Side::Native) {
        return Ok(());
    }
    let session_lock = session_lock(home, id)?;
    let Some(mut value) = record(home, id)? else {
        return Ok(());
    };
    let _reader_fence = super::history::fence_offline_reader(id);
    if value.side == Side::Native {
        return Ok(());
    }
    value.verify(session)?;
    let _location = value.location.pin()?;
    if value.side == Side::Archive {
        let source = &value.manifest.relative_path;
        let temporary = source.with_file_name(format!(".cutex-restore-{}", value.job));
        if transfer::digest(&value.source_home, source)?
            .is_none_or(|(digest, _)| digest != value.manifest)
        {
            let entry = transfer::stage(
                &value.location.path,
                &value.destination(),
                &value.source_home,
                &temporary,
                &value.manifest,
            )?;
            transfer::publish(
                &value.source_home,
                &temporary,
                source,
                &value.manifest,
                &entry,
            )?;
        }
        value.side = Side::NativePendingCleanup;
        save(home, &value)?;
    }
    ensure!(
        transfer::digest(&value.source_home, &value.manifest.relative_path)?
            .is_some_and(|(hash, _)| hash == value.manifest),
        "restored Native history no longer matches the archive manifest"
    );
    value.location.verify()?;
    transfer::remove_verified(
        &value.location.path,
        &value.destination(),
        &value.manifest,
        &value.archive_entry,
    )?;
    value.side = Side::Native;
    save(home, &value)?;
    // Keep a durable local-side receipt until the next migration overwrites it;
    // a failed lifecycle CAS can retry without having to see the old location.
    drop(session_lock);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_reader_sweep_keeps_active_leases_and_removes_abandoned_copies() {
        // An unrelated fork can retain a copy of a dropped lease until exec.
        // This test sweeps immediately after closing the last local descriptor.
        #[cfg(unix)]
        if crate::test_support::test_runs_in_private_home(
            "management::v2::archive_records::tests::archive_reader_sweep_keeps_active_leases_and_removes_abandoned_copies",
        ) {
            return;
        }
        let root = std::env::temp_dir().join(format!("cutex-reader-test-{}", uuid::Uuid::new_v4()));
        let active = create_reader_home(&root).unwrap();
        let stale_path = root.join(uuid::Uuid::new_v4().to_string());
        fs::create_dir(&stale_path).unwrap();
        drop(lock(&stale_path.join(".lease")).unwrap());
        let legacy = root.join(uuid::Uuid::new_v4().to_string());
        fs::create_dir(&legacy).unwrap();
        let interrupted = root.join(format!("{RETIRED_READER}{}", uuid::Uuid::new_v4()));
        fs::create_dir(&interrupted).unwrap();
        fs::write(interrupted.join("copied-history"), b"private fixture").unwrap();
        let foreign = root.join("foreign");
        fs::create_dir(&foreign).unwrap();

        sweep_reader_homes_at(&root).unwrap();
        assert!(active.path().is_dir());
        assert!(!stale_path.exists());
        assert!(!legacy.exists());
        assert!(!interrupted.exists());
        assert!(foreign.is_dir());
        let active_path = active.path.clone();
        drop(active);
        assert!(!active_path.exists());
        fs::remove_dir_all(&root).unwrap();
    }
}

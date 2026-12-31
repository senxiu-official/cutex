//! Durable Claude native-history transfer for an account change. The caller
//! owns the session operation lane and has stopped all writers of both copies.
use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use uuid::Uuid;

use super::fork_history;
use super::fork_history::account_files::SessionDirectory;

const LINEAGE_RECEIPT: &str = "account-switch-binding.json";
const HISTORY_STORE: &str = "claude-account-switch-history";
const LINEAGE_STORE: &str = "claude-account-switch-lineage";
const RETAINED_COPIES: usize = 2;

fn receipt_limit(store: &str) -> usize {
    match crate::store::spec(store).access {
        crate::store::Access::SmallConfig { max_bytes } => max_bytes,
        _ => unreachable!("Claude account switch receipts must have a config budget"),
    }
}

fn read_receipt<T: DeserializeOwned>(path: &Path, store: &str) -> anyhow::Result<Option<T>> {
    let limit = receipt_limit(store);
    let file = match fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut data = Vec::new();
    file.take((limit + 1) as u64).read_to_end(&mut data)?;
    ensure!(
        data.len() <= limit,
        "Claude account switch receipt exceeds its storage budget"
    );
    Ok(Some(serde_json::from_slice(&data)?))
}

fn save_receipt(path: &Path, store: &str, value: &impl Serialize) -> anyhow::Result<()> {
    let mut bytes = serde_json::to_vec_pretty(value)?;
    bytes.push(b'\n');
    ensure!(
        bytes.len() <= receipt_limit(store),
        "Claude account switch receipt exceeds its storage budget"
    );
    crate::config::atomic::write_private_bytes_atomic(path, &bytes)
}

#[derive(Serialize, Deserialize)]
pub(super) struct LineageReceipt {
    pub(super) native_id: String,
    pub(super) homes: Vec<PathBuf>,
    #[serde(default)]
    pub(super) applied_home: Option<PathBuf>,
}

impl LineageReceipt {
    pub(super) fn open(state_dir: &Path) -> anyhow::Result<Option<Self>> {
        read_receipt(&state_dir.join(LINEAGE_RECEIPT), LINEAGE_STORE)
            .context("read Claude account switch lineage receipt")
    }

    pub(super) fn save(&self, state_dir: &Path) -> anyhow::Result<()> {
        save_receipt(&state_dir.join(LINEAGE_RECEIPT), LINEAGE_STORE, self)
            .context("save Claude account switch lineage receipt")
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct HistoryRecord {
    snapshots: BTreeMap<PathBuf, Snapshot>,
    pending: Option<Transfer>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    verification: Option<Verification>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    retained: BTreeMap<PathBuf, VecDeque<RetainedCopy>>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Snapshot {
    native_id: String,
    transcript: Option<PathBuf>,
    fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transcriptless_history: Option<(PathBuf, String)>,
    #[serde(default)]
    directories: BTreeMap<SessionDirectory, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Verification {
    pub(super) operation: Uuid,
    pub(super) target_home: PathBuf,
    native_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct RetainedCopy {
    operation: Uuid,
    native_id: String,
    transcript: Option<PathBuf>,
    directories: Vec<SessionDirectory>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Transfer {
    operation: Uuid,
    source_home: PathBuf,
    source_transcript: PathBuf,
    target_home: PathBuf,
    destination: Snapshot,
    displaced: bool,
}

pub(super) struct AccountSwitchHistory {
    path: PathBuf,
    record: HistoryRecord,
}

/// An account-switch copy Cutex keeps for a session in one account home.
#[derive(Debug)]
pub(super) struct SwitchCopy {
    pub(super) home: PathBuf,
    pub(super) native_id: String,
    pub(super) operation: Uuid,
    /// `projects/<slug>/<native_id>.jsonl` in `home`, naming the project that holds the copy.
    pub(super) transcript: Option<PathBuf>,
    /// Staged by an unfinished transfer rather than retained after a displaced one.
    pub(super) prepared: bool,
}

pub(super) struct SessionSwitchCopies {
    /// Account homes the session's switch receipt mentions.
    pub(super) homes: Vec<PathBuf>,
    /// Native ids the receipt mentions. A revert after a switch replaces the session's id,
    /// so these can differ from its current one.
    pub(super) native_ids: Vec<String>,
    pub(super) copies: Vec<SwitchCopy>,
}

/// Everything the switch receipt in `state_dir` registers, so that deleting the session also
/// moves the copies; nothing else prunes them once the receipt is gone. The receipt belongs
/// to one Cutex session, so every native id in it is that session's.
pub(super) fn session_switch_copies(state_dir: &Path) -> anyhow::Result<SessionSwitchCopies> {
    let record = AccountSwitchHistory::open(state_dir)?.record;
    let mut found = SessionSwitchCopies { homes: Vec::new(), native_ids: Vec::new(), copies: Vec::new() };
    for (home, snapshot) in &record.snapshots {
        found.homes.push(home.clone());
        found.native_ids.push(snapshot.native_id.clone());
    }
    for (home, retained) in &record.retained {
        for copy in retained {
            found.homes.push(home.clone());
            found.native_ids.push(copy.native_id.clone());
            found.copies.push(SwitchCopy {
                home: home.clone(),
                native_id: copy.native_id.clone(),
                operation: copy.operation,
                transcript: copy.transcript.clone(),
                prepared: false,
            });
        }
    }
    if let Some(pending) = record.pending {
        found.homes.push(pending.target_home.clone());
        found.native_ids.push(pending.destination.native_id.clone());
        // An interruption can leave both the staged copy and the displaced older copy.
        for prepared in [true, false] {
            found.copies.push(SwitchCopy {
                home: pending.target_home.clone(),
                native_id: pending.destination.native_id.clone(),
                operation: pending.operation,
                transcript: pending.destination.transcript.clone(),
                prepared,
            });
        }
    }
    if let Some(verification) = record.verification {
        found.homes.push(verification.target_home);
        found.native_ids.push(verification.native_id);
    }
    Ok(found)
}

impl AccountSwitchHistory {
    pub(super) fn open(state_dir: &Path) -> anyhow::Result<Self> {
        let path = state_dir.join("account-switch-history.json");
        let record = read_receipt(&path, HISTORY_STORE)
            .context("read Claude account history transfer receipt")?
            .unwrap_or_default();
        Ok(Self { path, record })
    }

    fn save(&self) -> anyhow::Result<()> {
        save_receipt(&self.path, HISTORY_STORE, &self.record)
            .context("save Claude account history transfer receipt")
    }

    pub(super) fn transfer(
        &mut self,
        source: &Path,
        target: &Path,
        native_id: &str,
    ) -> anyhow::Result<()> {
        self.prune_retained(target)?;
        self.replay(source, target, native_id)?;
        let transcript = fork_history::locate_fork_transcript(source, native_id)?
            .context("cannot switch accounts because the current Claude transcript is missing")?;
        let stale_target = self.check_target(target, native_id)?;
        if let Some(existing) = stale_target.transcript.as_ref() {
            ensure!(
                transcript.strip_prefix(source)? == existing.strip_prefix(target)?,
                "Claude transcript project path changed between accounts"
            );
        }
        let operation = Uuid::new_v4();
        let (target_transcript, fingerprint) = fork_history::prepare_account_history(
            source,
            target,
            native_id,
            &transcript,
            operation,
            &crate::config::paths::config_dir()?,
        )?;
        let mut directories = BTreeMap::new();
        for directory in SessionDirectory::ALL {
            if let Some(fingerprint) = directory.prepare(source, target, native_id, operation)? {
                directories.insert(directory, fingerprint);
            }
        }
        self.record.pending = Some(Transfer {
            operation,
            source_home: source.to_path_buf(),
            source_transcript: transcript,
            target_home: target.to_path_buf(),
            destination: Snapshot {
                native_id: native_id.to_string(),
                transcript: Some(target_transcript),
                fingerprint: Some(fingerprint),
                transcriptless_history: None,
                directories,
            },
            displaced: stale_target.is_empty(),
        });
        self.save()?;
        self.replay(source, target, native_id)
    }

    fn replay(&mut self, source: &Path, target: &Path, native_id: &str) -> anyhow::Result<()> {
        let Some(pending) = &self.record.pending else {
            return Ok(());
        };
        ensure!(
            pending.source_home == source
                && pending.target_home == target
                && pending.destination.native_id == native_id,
            "finish the interrupted Claude history transfer to its original target account first"
        );
        if !pending.displaced {
            let older = self
                .record
                .snapshots
                .get(target)
                .context("missing prior Claude transcript fingerprint")?;
            if let Some(transcript) = &older.transcript {
                fork_history::retain_previous_history(
                    target,
                    native_id,
                    transcript,
                    older
                        .fingerprint
                        .as_deref()
                        .context("missing prior fingerprint")?,
                    pending.operation,
                )?;
            }
            if let Some((transcript, fingerprint)) = &older.transcriptless_history {
                fork_history::retain_transcriptless_history(
                    target,
                    native_id,
                    transcript,
                    fingerprint,
                    pending.operation,
                )?;
            }
            for directory in SessionDirectory::ALL {
                directory.retain(
                    target,
                    native_id,
                    pending.operation,
                    older.directories.get(&directory).map(String::as_str),
                )?;
            }
            self.record
                .retained
                .entry(target.to_path_buf())
                .or_default()
                .push_back(RetainedCopy {
                    operation: pending.operation,
                    native_id: native_id.to_string(),
                    transcript: older.transcript.clone().or_else(|| {
                        older
                            .transcriptless_history
                            .as_ref()
                            .map(|(path, _)| path.clone())
                    }),
                    directories: older.directories.keys().copied().collect(),
                });
            self.record.pending.as_mut().unwrap().displaced = true;
            self.save()?;
        }
        let pending = self.record.pending.as_ref().unwrap();
        for directory in SessionDirectory::ALL {
            directory.publish(
                target,
                native_id,
                pending.operation,
                pending
                    .destination
                    .directories
                    .get(&directory)
                    .map(String::as_str),
            )?;
        }
        fork_history::publish_account_history(
            target,
            native_id,
            pending
                .destination
                .transcript
                .as_deref()
                .context("missing prepared transcript")?,
            pending.operation,
            pending
                .destination
                .fingerprint
                .as_deref()
                .context("missing prepared fingerprint")?,
        )?;
        let pending = self.record.pending.take().unwrap();
        self.record.snapshots.insert(
            source.to_path_buf(),
            Snapshot {
                native_id: native_id.to_string(),
                transcript: Some(pending.source_transcript),
                fingerprint: pending.destination.fingerprint.clone(),
                transcriptless_history: None,
                directories: pending.destination.directories.clone(),
            },
        );
        self.record
            .snapshots
            .insert(target.to_path_buf(), pending.destination);
        self.save()?;
        self.prune_retained(target)
    }

    // Pruning the oldest registered copy can discard verifier metadata, a
    // conversation tail abandoned by a revert, or edits made outside Cutex
    // before verification settled. This removes only displaced copies.
    fn prune_retained(&mut self, target: &Path) -> anyhow::Result<()> {
        while let Some(oldest) = self
            .record
            .retained
            .get(target)
            .filter(|copies| copies.len() > RETAINED_COPIES)
            .and_then(|copies| copies.front())
        {
            if let Some(transcript) = &oldest.transcript {
                fork_history::remove_retained_history(
                    target,
                    &oldest.native_id,
                    transcript,
                    oldest.operation,
                )?;
            }
            for directory in &oldest.directories {
                directory.remove_retained(target, oldest.operation)?;
            }
            self.record.retained.get_mut(target).unwrap().pop_front();
            self.save()?;
        }
        Ok(())
    }

    fn check_target(&self, target: &Path, native_id: &str) -> anyhow::Result<Snapshot> {
        let current = Snapshot::read(target, native_id)?;
        if !current.is_empty() {
            let known = self
                .record
                .snapshots
                .get(target)
                .filter(|saved| {
                    saved.native_id == native_id && saved.transcript == current.transcript
                })
                .context("target Claude history was not created by an earlier account switch")?;
            ensure!(
                *known == current,
                "target Claude history changed since the agent last used that account"
            );
        }
        Ok(current)
    }

    pub(super) fn begin_verification(
        &mut self,
        target: &Path,
        native_id: &str,
    ) -> anyhow::Result<Verification> {
        ensure!(
            self.record.verification.is_none() && self.record.pending.is_none(),
            "finish the interrupted Claude account switch first"
        );
        let before = self.check_target(target, native_id)?;
        let verification = Verification {
            operation: Uuid::new_v4(),
            target_home: target.to_path_buf(),
            native_id: native_id.to_owned(),
        };
        self.record.verification = Some(verification.clone());
        self.record.snapshots.insert(target.to_path_buf(), before);
        self.save()?;
        Ok(verification)
    }

    pub(super) fn verification(&self, native_id: &str) -> anyhow::Result<Option<Verification>> {
        if let Some(verification) = &self.record.verification {
            ensure!(
                verification.native_id == native_id,
                "Claude verification session identity changed"
            );
        }
        Ok(self.record.verification.clone())
    }

    /// Call only after the verifier and its native child are confirmed stopped.
    pub(super) fn finish_verification(
        &mut self,
        verification: &Verification,
    ) -> anyhow::Result<()> {
        ensure!(
            self.record
                .verification
                .as_ref()
                .is_some_and(|active| active.operation == verification.operation),
            "Claude verification receipt changed"
        );
        let target = &verification.target_home;
        match fs::symlink_metadata(target) {
            Ok(_) => self.refresh_target(target, &verification.native_id)?,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                self.record.snapshots.remove(target);
                self.record.retained.remove(target);
                eprintln!(
                    "discarding interrupted Claude account verification {}: target account directory no longer exists ({})",
                    verification.operation, target.display()
                );
            }
            Err(error) => return Err(error).context("check Claude verification target directory"),
        }
        self.record.verification = None;
        self.save()
    }

    pub(super) fn observe_target(&mut self, target: &Path, native_id: &str) -> anyhow::Result<()> {
        self.refresh_target(target, native_id)?;
        self.save()
    }

    fn refresh_target(&mut self, target: &Path, native_id: &str) -> anyhow::Result<()> {
        let snapshot = Snapshot::read(target, native_id)?;
        if let Some(saved) = self.record.snapshots.get(target) {
            ensure!(
                saved.native_id == native_id
                    && (saved.transcript.is_none() || saved.transcript == snapshot.transcript),
                "target Claude history identity changed"
            );
        }
        self.record.snapshots.insert(target.to_path_buf(), snapshot);
        Ok(())
    }

    pub(super) fn verify_source(&self, source: &Path, native_id: &str) -> anyhow::Result<()> {
        let snapshot = self
            .record
            .snapshots
            .get(source)
            .context("missing source Claude transcript fingerprint")?;
        ensure!(
            *snapshot == Snapshot::read(source, native_id)?,
            "source Claude history changed during account verification"
        );
        Ok(())
    }
}

impl Snapshot {
    fn read(home: &Path, native_id: &str) -> anyhow::Result<Self> {
        let transcript = fork_history::locate_fork_transcript(home, native_id)?;
        let fingerprint = transcript
            .as_ref()
            .map(|path| fork_history::history_fingerprint(home, native_id, path))
            .transpose()?;
        let transcriptless_history = if transcript.is_none() {
            fork_history::locate_transcriptless_history(home, native_id)?
        } else {
            None
        };
        Ok(Self {
            native_id: native_id.to_owned(),
            transcript,
            fingerprint,
            transcriptless_history,
            directories: directory_fingerprints(home, native_id)?,
        })
    }

    fn is_empty(&self) -> bool {
        self.transcript.is_none()
            && self.transcriptless_history.is_none()
            && self.directories.is_empty()
    }
}

fn directory_fingerprints(
    home: &Path,
    native_id: &str,
) -> anyhow::Result<BTreeMap<SessionDirectory, String>> {
    let mut fingerprints = BTreeMap::new();
    for directory in SessionDirectory::ALL {
        if let Some(fingerprint) = directory.fingerprint(home, native_id)? {
            fingerprints.insert(directory, fingerprint);
        }
    }
    Ok(fingerprints)
}

#[cfg(test)]
mod tests {
    use super::*;

    const NATIVE_ID: &str = "770e8400-e29b-41d4-a716-446655440002";

    fn transcript(home: &Path) -> PathBuf {
        home.join("projects/work")
            .join(format!("{NATIVE_ID}.jsonl"))
    }

    fn write_transcript(home: &Path, text: &str) {
        let file = transcript(home);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, text).unwrap();
    }

    #[test]
    fn interrupted_verification_recovers_the_copy_and_keeps_a_bounded_history() {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let source = home.root().join("a");
        let target = home.root().join("b");
        let state = home.root().join("state");
        fs::create_dir(&target).unwrap();
        fs::create_dir(&state).unwrap();
        write_transcript(&source, "source before verification");

        let mut history = AccountSwitchHistory::open(&state).unwrap();
        history.transfer(&source, &target, NATIVE_ID).unwrap();
        let verification = history.begin_verification(&target, NATIVE_ID).unwrap();
        write_transcript(&target, "adapter added native metadata");
        drop(history);

        let mut recovered = AccountSwitchHistory::open(&state).unwrap();
        let interrupted = recovered.verification(NATIVE_ID).unwrap().unwrap();
        assert_eq!(interrupted.operation, verification.operation);
        assert!(recovered.check_target(&target, NATIVE_ID).is_err());
        recovered.finish_verification(&interrupted).unwrap();
        for turn in 1..=4 {
            write_transcript(&source, &format!("source turn {turn}"));
            recovered.transfer(&source, &target, NATIVE_ID).unwrap();
        }
        let retained: Vec<_> = fs::read_dir(transcript(&target).parent().unwrap())
            .unwrap()
            .filter_map(|entry| {
                let path = entry.unwrap().path();
                (path.extension()?.to_str()? == "transcript")
                    .then(|| fs::read_to_string(path).unwrap())
            })
            .collect();
        assert_eq!(retained.len(), RETAINED_COPIES);
        assert!(retained.contains(&"source turn 2".to_owned()));
        assert!(retained.contains(&"source turn 3".to_owned()));
        assert_eq!(
            fs::read_to_string(transcript(&target)).unwrap(),
            "source turn 4"
        );
        write_transcript(&target, "independently changed after verification");
        assert!(recovered
            .transfer(&source, &target, NATIVE_ID)
            .unwrap_err()
            .to_string()
            .contains("target Claude history changed"));
        assert!(AccountSwitchHistory::open(&state)
            .unwrap()
            .verification(NATIVE_ID)
            .unwrap()
            .is_none());
    }

    #[test]
    fn session_deletion_moves_every_switch_copy_and_session_directory() {
        const OTHER_ID: &str = "880e8400-e29b-41d4-a716-446655440003";
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let source = home.root().join("a");
        let target = home.root().join("b");
        let state = home.root().join("state");
        fs::create_dir(&target).unwrap();
        fs::create_dir(&state).unwrap();
        let session_files = |account: &Path, text: &str| {
            for directory in ["file-history", "tasks"] {
                let path = account.join(directory).join(NATIVE_ID);
                fs::create_dir_all(&path).unwrap();
                fs::write(path.join("v1"), text).unwrap();
            }
        };
        for account in [&source, &target] {
            for directory in ["file-history", "tasks"] {
                let other = account.join(directory).join(OTHER_ID);
                fs::create_dir_all(&other).unwrap();
                fs::write(other.join("v1"), "other session").unwrap();
            }
            fs::create_dir_all(account.join("projects/work")).unwrap();
            fs::write(account.join("projects/work").join(format!("{OTHER_ID}.jsonl")), "other").unwrap();
        }
        let mut history = AccountSwitchHistory::open(&state).unwrap();
        for turn in 1..=3 {
            write_transcript(&source, &format!("source turn {turn}"));
            session_files(&source, &format!("edit {turn}"));
            history.transfer(&source, &target, NATIVE_ID).unwrap();
        }
        // Switching back retains the first account's previous copy there too.
        history.transfer(&target, &source, NATIVE_ID).unwrap();
        drop(history);

        let switched = session_switch_copies(&state).unwrap();
        assert_eq!(switched.native_ids.iter().collect::<std::collections::BTreeSet<_>>().into_iter().collect::<Vec<_>>(), [NATIVE_ID]);
        assert!(switched.copies.iter().any(|copy| copy.home == target));
        assert!(switched.copies.iter().any(|copy| copy.home == source));
        assert!(switched.copies.iter().all(|copy| copy.native_id == NATIVE_ID));
        let recovery = home.root().join("recovery");
        for account in [&source, &target] {
            let copies: Vec<_> = switched.copies.iter().filter(|copy| &copy.home == account).collect();
            let found = fork_history::session_home_history(account.clone(), Some(NATIVE_ID), &[NATIVE_ID.to_owned()], &copies)
                .unwrap()
                .unwrap();
            assert!(found
                .relative_paths()
                .any(|path| path.to_string_lossy().contains(".cutex-account-switch-")));
            found.move_aside(&recovery).unwrap();
        }
        for account in [&source, &target] {
            for directory in ["projects/work", "file-history", "tasks"] {
                let names: Vec<_> = fs::read_dir(account.join(directory))
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                    .collect();
                assert!(
                    names.iter().all(|name| name.starts_with(OTHER_ID)),
                    "{} kept {names:?}",
                    account.join(directory).display()
                );
                assert!(!names.is_empty());
            }
        }
        let recovered = walk(&recovery);
        assert!(recovered.iter().filter(|path| path.ends_with(".transcript")).count() >= 3);
        assert!(recovered.iter().any(|path| path.contains("file-history") && path.ends_with(".retained")));
    }

    fn walk(root: &Path) -> Vec<String> {
        let mut found = Vec::new();
        for entry in fs::read_dir(root).unwrap() {
            let path = entry.unwrap().path();
            found.push(path.to_string_lossy().into_owned());
            if path.is_dir() {
                found.extend(walk(&path));
            }
        }
        found
    }

    #[test]
    fn interrupted_empty_verification_recovers_a_transcript_or_task_directory() {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let source = home.root().join("a");
        write_transcript(&source, "new source turn");
        for with_transcript in [false, true] {
            let root = home.root().join(if with_transcript {
                "transcript"
            } else {
                "tasks"
            });
            let target = root.join("b");
            fs::create_dir_all(&target).unwrap();
            let mut history = AccountSwitchHistory::open(&root).unwrap();
            history.begin_verification(&target, NATIVE_ID).unwrap();
            let tasks = target.join("tasks").join(NATIVE_ID);
            fs::create_dir_all(&tasks).unwrap();
            fs::write(tasks.join("1.json"), "probe metadata").unwrap();
            let tree = target.join("projects/work").join(NATIVE_ID);
            fs::create_dir_all(&tree).unwrap();
            fs::write(tree.join("metadata.json"), "probe metadata").unwrap();
            if with_transcript {
                write_transcript(&target, "new target transcript");
            }
            drop(history);

            let mut recovered = AccountSwitchHistory::open(&root).unwrap();
            let interrupted = recovered.verification(NATIVE_ID).unwrap().unwrap();
            recovered.finish_verification(&interrupted).unwrap();
            recovered.check_target(&target, NATIVE_ID).unwrap();
            recovered.transfer(&source, &target, NATIVE_ID).unwrap();
            assert_eq!(
                fs::read_to_string(transcript(&target)).unwrap(),
                "new source turn"
            );
            assert!(!tasks.exists());
            assert!(!tree.join("metadata.json").exists());
            let retained = recovered.record.retained[&target].back().unwrap();
            let backup = tree.parent().unwrap().join(format!(
                ".cutex-account-switch-{}.history",
                retained.operation
            ));
            assert_eq!(
                fs::read_to_string(backup.join("metadata.json")).unwrap(),
                "probe metadata"
            );
            fs::remove_file(transcript(&target)).unwrap();
            fs::remove_dir(&tree).unwrap();
            let empty = recovered.begin_verification(&target, NATIVE_ID).unwrap();
            recovered.finish_verification(&empty).unwrap();
        }
    }

    #[test]
    fn removed_verification_target_no_longer_blocks_another_account_switch() {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let source = home.root().join("a");
        let removed = home.root().join("b");
        let next = home.root().join("c");
        let state = home.root().join("state");
        for directory in [&removed, &next, &state] {
            fs::create_dir(directory).unwrap();
        }
        write_transcript(&source, "source history survives");
        let mut history = AccountSwitchHistory::open(&state).unwrap();
        history.transfer(&source, &removed, NATIVE_ID).unwrap();
        history.transfer(&source, &removed, NATIVE_ID).unwrap();
        history.begin_verification(&removed, NATIVE_ID).unwrap();
        drop(history);
        fs::rename(&removed, home.root().join("removed-by-owner")).unwrap();

        let mut recovered = AccountSwitchHistory::open(&state).unwrap();
        let verification = recovered.verification(NATIVE_ID).unwrap().unwrap();
        recovered.finish_verification(&verification).unwrap();
        let mut recovered = AccountSwitchHistory::open(&state).unwrap();
        assert!(recovered.verification(NATIVE_ID).unwrap().is_none());
        assert!(!recovered.record.snapshots.contains_key(&removed));
        assert!(!recovered.record.retained.contains_key(&removed));
        recovered.transfer(&source, &next, NATIVE_ID).unwrap();
        assert_eq!(
            fs::read_to_string(transcript(&next)).unwrap(),
            "source history survives"
        );
    }
}

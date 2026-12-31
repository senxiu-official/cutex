//! Read bridge receipts and restore their immutable ZIPs into a private Native home.
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, FileTimes, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, UNIX_EPOCH};

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{archive_location, archive_records as records, storage_cleanup_fs as files};
use crate::platform::lock_accounting::checked_operation;
use crate::session::model::CutexSessionRecord;

const INDEX: &str = "runtime/archive-migration/keeper-v1.json";
const SOURCE: &str = "runtime/light/agents";
const MAX_MANIFEST: u64 = 4 * 1024 * 1024;
const MAX_INVENTORY: u64 = 32 * 1024 * 1024;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Receipt {
    session_id: String,
    archived_at: chrono::DateTime<chrono::Utc>,
    executed_at: chrono::DateTime<chrono::Utc>,
    original_path: PathBuf,
    file_count: usize,
    byte_count: u64,
    sha256: String,
    archive_file: String,
}

#[derive(Default, Deserialize, Serialize)]
struct Index {
    location: Option<records::Location>,
    receipts: BTreeMap<String, Receipt>,
}

fn native_id(id: &str) -> Option<&str> {
    let id = id.strip_prefix("cutex.")?;
    (uuid::Uuid::parse_str(id).ok()?.to_string() == id).then_some(id)
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn normalized(path: &Path) -> String {
    let path = path.to_string_lossy();
    let path = crate::agent_management::strip_verbatim_prefix(&path);
    if cfg!(windows) {
        path.replace('\\', "/").to_lowercase()
    } else {
        path
    }
}

fn read_receipts(home: &Path, input: File) -> Result<BTreeMap<String, Receipt>> {
    let len = input.metadata()?.len();
    ensure!(
        len <= MAX_MANIFEST,
        "keeper manifest exceeds its size limit"
    );
    let home = home.canonicalize()?;
    let mut input = BufReader::new(input.take(len));
    let mut bytes = Vec::new();
    let mut receipts = BTreeMap::new();
    let mut line = 0;
    let mut rejected = 0;
    loop {
        bytes.clear();
        if input.read_until(b'\n', &mut bytes)? == 0 || bytes.last() != Some(&b'\n') {
            break; // An interrupted append is not a committed receipt.
        }
        line += 1;
        match parse_receipt(&bytes, &home) {
            Ok(receipt)
                if receipts
                    .get(&receipt.session_id)
                    .is_none_or(|previous: &Receipt| {
                        previous.executed_at <= receipt.executed_at
                    }) =>
            {
                receipts.insert(receipt.session_id.clone(), receipt);
            }
            Ok(_) => {}
            Err(error) => {
                rejected += 1;
                if rejected <= 5 {
                    eprintln!("keeper manifest skipped line {line}: {error:#}");
                }
            }
        }
    }
    if rejected > 5 {
        eprintln!("keeper manifest skipped {rejected} invalid lines");
    }
    Ok(receipts)
}

fn parse_receipt(bytes: &[u8], home: &Path) -> Result<Receipt> {
    let receipt: Receipt = serde_json::from_slice(bytes)?;
    let native = native_id(&receipt.session_id).context("invalid keeper session ID")?;
    ensure!(
        normalized(&receipt.original_path) == normalized(&home.join(SOURCE).join(native)),
        "invalid keeper source path"
    );
    let stem = receipt
        .archive_file
        .strip_suffix(".zip")
        .context("invalid keeper ZIP name")?;
    let suffix = stem
        .strip_prefix(&receipt.session_id)
        .context("invalid keeper ZIP name")?;
    ensure!(
        suffix.is_empty()
            || suffix.strip_prefix('.').is_some_and(|text| {
                text.len() == 32
                    && text
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            }),
        "invalid keeper ZIP name"
    );
    ensure!(is_sha256(&receipt.sha256), "invalid keeper ZIP digest");
    Ok(receipt)
}

fn index(home: &Path) -> Result<Index> {
    Ok(records::read(&home.join(INDEX))?.unwrap_or_default())
}

pub(super) fn stats(home: &Path) -> Result<(usize, u64)> {
    let index = index(home)?;
    Ok((
        index.receipts.len(),
        index.receipts.values().fold(0u64, |total, receipt| {
            total.saturating_add(receipt.byte_count)
        }),
    ))
}

pub(super) fn refresh(home: &Path) -> Result<()> {
    let configured = archive_location::read(home)?;
    if let Some(root) = configured.path {
        if let Some(identity) = configured.binding {
            records::Location {
                path: root.clone(),
                identity,
            }
            .verify()?;
        }
        import_at(home, &root)?;
    }
    Ok(())
}

fn refresh_for_restore(home: &Path) -> Result<Index> {
    if let Err(error) = refresh(home) {
        eprintln!("keeper archive refresh failed; using the saved index: {error:#}");
    }
    index(home)
}

fn import_at(home: &Path, root: &Path) -> Result<()> {
    let location = match records::Location::bind(home, root) {
        Ok(location) => location,
        Err(_) if !root.try_exists()? => return Ok(()),
        Err(err) => return Err(err),
    };
    let _pin = location.pin()?;
    // All record writers use the same lock. Preserve imported data if the
    // volume is absent or a later append is incomplete.
    let _lock = records::lock_wait(&home.join("runtime/archive-migration/keeper-import.lock"))?;
    let Some(input) =
        files::open_archive_rollout_if_exists(&location.path, Path::new("manifest.jsonl"))?
    else {
        return Ok(());
    };
    let mut index = index(home)?;
    ensure!(
        index
            .location
            .as_ref()
            .is_none_or(|previous| previous == &location),
        "keeper volume identity changed"
    );
    let mut entries = read_receipts(home, input)?;
    entries.retain(|id, entry| {
        index
            .receipts
            .get(id)
            .is_none_or(|prior| prior.executed_at <= entry.executed_at)
    });
    let changed = entries
        .iter()
        .any(|(id, entry)| index.receipts.get(id) != Some(entry));
    if changed {
        index.location = Some(location);
        index.receipts.extend(entries);
        let bytes = serde_json::to_vec_pretty(&index)?;
        ensure!(
            bytes.len() <= MAX_MANIFEST as usize,
            "keeper import index exceeds its size limit"
        );
        crate::config::atomic::write_private_bytes_atomic(&home.join(INDEX), &bytes)?;
    }
    Ok(())
}

#[derive(Deserialize)]
struct Member {
    dir: bool,
    size: u64,
    modified: u64,
    created: u64,
    attributes: u32,
    sha256: Option<String>,
    junction: Option<PathBuf>,
}

fn valid_name(name: &str) -> bool {
    name == "."
        || name.split('/').all(|component| {
            if component.is_empty()
                || component == "."
                || component == ".."
                || component.ends_with(['.', ' '])
                || component
                    .chars()
                    .any(|c| c.is_control() || "\\:<>\"|?*".contains(c))
            {
                return false;
            }
            let stem = component
                .split('.')
                .next()
                .unwrap_or("")
                .trim_end()
                .to_ascii_uppercase();
            !matches!(
                stem.as_str(),
                "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
            ) && !["COM", "LPT"].iter().any(|prefix| {
                stem.strip_prefix(prefix).is_some_and(|number| {
                    matches!(
                        number,
                        "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                    )
                })
            })
        })
}

fn admit_size(required: u64, available: u64) -> Result<()> {
    ensure!(
        available >= required.saturating_add(64 * 1024 * 1024),
        "insufficient free space for keeper restore"
    );
    Ok(())
}

fn digest(mut input: impl Read, mut output: impl Write, max: u64) -> Result<(u64, String)> {
    let mut total = 0u64;
    let mut hash = Sha256::new();
    let mut buffer = vec![0; 256 * 1024];
    loop {
        let n = input.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        total = total
            .checked_add(n as u64)
            .context("archive size overflow")?;
        ensure!(total <= max, "keeper data exceeds the recorded length");
        hash.update(&buffer[..n]);
        output.write_all(&buffer[..n])?;
    }
    Ok((total, format!("{:x}", hash.finalize())))
}

fn validated_inventory(
    archive: &mut zip::ZipArchive<File>,
    shared: &Path,
    receipt: &Receipt,
) -> Result<BTreeMap<String, Member>> {
    ensure!(
        archive.len() == receipt.file_count.saturating_add(1),
        "unexpected keeper ZIP entries"
    );
    let mut names = BTreeSet::new();
    for i in 0..archive.len() {
        let entry = archive.by_index(i)?;
        ensure!(
            names.insert(entry.name()?.into_owned()) && !entry.is_symlink(),
            "duplicate or linked keeper ZIP entry"
        );
    }
    let mut inventory = archive.by_name("inventory.json")?;
    ensure!(
        inventory.size() <= MAX_INVENTORY,
        "keeper inventory exceeds its size limit"
    );
    let mut data = Vec::new();
    (&mut inventory)
        .take(MAX_INVENTORY + 1)
        .read_to_end(&mut data)?;
    ensure!(
        data.len() as u64 <= MAX_INVENTORY,
        "keeper inventory exceeds its size limit"
    );
    drop(inventory);
    let items: BTreeMap<String, Member> = serde_json::from_slice(&data)?;
    ensure!(
        items
            .get(".")
            .is_some_and(|item| item.dir && item.junction.is_none()),
        "missing keeper root metadata"
    );
    let mut logical = 0u64;
    let mut seen = BTreeSet::new();
    for (name, item) in &items {
        ensure!(
            valid_name(name) && seen.insert(name.to_lowercase()),
            "unsafe or duplicate keeper member"
        );
        ensure!(
            item.attributes & !0x27 == 0,
            "unsupported keeper file attributes"
        );
        if name != "." {
            let parent = name.rsplit_once('/').map_or(".", |(parent, _)| parent);
            ensure!(
                items
                    .get(parent)
                    .is_some_and(|item| item.dir && item.junction.is_none()),
                "keeper member has no plain parent directory"
            );
        }
        if let Some(link) = &item.junction {
            ensure!(
                item.dir
                    && matches!(name.as_str(), "skills" | "plugins" | "memories")
                    && normalized(link) == normalized(&shared.join(name)),
                "unrecognized keeper junction"
            );
        }
        if item.dir {
            ensure!(
                item.size == 0 && item.sha256.is_none(),
                "invalid keeper directory metadata"
            );
            continue;
        }
        ensure!(
            names.remove(&format!("data/{name}")) && item.sha256.as_deref().is_some_and(is_sha256),
            "missing keeper ZIP member or digest"
        );
        logical = logical
            .checked_add(item.size)
            .context("keeper byte count overflow")?;
    }
    ensure!(
        logical == receipt.byte_count && names == BTreeSet::from(["inventory.json".into()]),
        "keeper ZIP inventory does not match receipt"
    );
    Ok(items)
}

fn unpack(input: File, target: &Path, shared: &Path, receipt: &Receipt) -> Result<()> {
    let mut archive = zip::ZipArchive::new(input)?;
    let items = validated_inventory(&mut archive, shared, receipt)?;
    for (name, item) in items.iter().filter(|(name, item)| item.dir && *name != ".") {
        let path = target.join(name);
        if item.junction.is_some() {
            let source = shared.join(name);
            let metadata = fs::symlink_metadata(&source)?;
            ensure!(
                metadata.is_dir() && !archive_location::linked(&metadata),
                "shared Native asset path changed"
            );
            crate::platform::shared_assets::link_directory(&source, &path)?;
        } else {
            fs::create_dir(&path)?;
        }
    }
    for (name, item) in items.iter().filter(|(_, item)| !item.dir) {
        let entry = archive.by_name(&format!("data/{name}"))?;
        ensure!(entry.size() == item.size, "keeper ZIP member size changed");
        let mut output = files::create_archive_file(target, Path::new(name))?;
        let (size, hash) = digest(entry, &mut output, item.size)?;
        ensure!(
            size == item.size && Some(hash.as_str()) == item.sha256.as_deref(),
            "keeper ZIP member failed verification"
        );
        set_times(&output, item)?;
        output.sync_all()?;
        drop(output);
        restore_attributes(&target.join(name), item)?;
    }
    // Set parent timestamps after writing all of their children.
    for (name, item) in items
        .iter()
        .rev()
        .filter(|(_, item)| item.dir && item.junction.is_none())
    {
        let path = target.join(name);
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            options.access_mode(0x100).custom_flags(0x0220_0000);
        }
        set_times(&options.open(&path)?, item)?;
        restore_attributes(&path, item)?;
    }
    Ok(())
}

fn set_times(file: &File, item: &Member) -> Result<()> {
    let times = FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_nanos(item.modified));
    #[cfg(windows)]
    let times = {
        use std::os::windows::fs::FileTimesExt;
        times.set_created(UNIX_EPOCH + Duration::from_nanos(item.created))
    };
    let _ = item.created;
    Ok(file.set_times(times)?)
}

fn restore_attributes(path: &Path, item: &Member) -> Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::SetFileAttributesW;
        let path: Vec<_> = path.as_os_str().encode_wide().chain(Some(0)).collect();
        let flags = if item.attributes == 0 {
            0x80
        } else {
            item.attributes
        };
        ensure!(
            unsafe { SetFileAttributesW(path.as_ptr(), flags) } != 0,
            "could not restore keeper file attributes: {}",
            io::Error::last_os_error()
        );
    }
    #[cfg(not(windows))]
    let _ = (path, item);
    Ok(())
}

fn plain_directory(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            ensure!(
                metadata.is_dir() && !archive_location::linked(&metadata),
                "Native home path was replaced"
            );
            Ok(true)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err.into()),
    }
}

fn restore_one(
    home: &Path,
    path: &Path,
    location: &records::Location,
    receipt: &Receipt,
) -> Result<()> {
    let _pin = location.pin()?;
    let input = verified_input(location, receipt)?;
    let parent = path.parent().context("Native home has no parent")?;
    let destination = path.file_name().context("Native home has no name")?;
    let stage = PathBuf::from(format!(".keeper-restore-{}", destination.to_string_lossy()));
    let staged = parent.join(&stage);
    remove_stage(parent, &staged)?;
    admit_size(receipt.byte_count, fs2::available_space(parent)?)?;
    files::create_archive_directory(&staged)?;
    let result = (|| {
        unpack(input, &staged, &home.join("codex-home"), receipt)?;
        location.verify()?;
        files::publish_archive_directory(parent, &stage, Path::new(destination))
    })();
    if result.is_err() {
        let _ = remove_stage(parent, &staged);
    }
    result
}

fn verified_input(location: &records::Location, receipt: &Receipt) -> Result<File> {
    let relative = Path::new("light-agents").join(&receipt.archive_file);
    let mut input = files::open_archive_rollout(&location.path, &relative)?;
    let length = input.metadata()?.len();
    ensure!(
        digest(&mut input, io::sink(), length)? == (length, receipt.sha256.clone()),
        "keeper ZIP failed receipt SHA-256 verification"
    );
    use std::io::Seek;
    input.rewind()?;
    Ok(input)
}

fn verify_hot(
    home: &Path,
    path: &Path,
    location: &records::Location,
    receipt: &Receipt,
) -> Result<()> {
    let _native = files::pin_archive_directory(path)?;
    let _archive = location.pin()?;
    let mut archive = zip::ZipArchive::new(verified_input(location, receipt)?)?;
    let inventory = validated_inventory(&mut archive, &home.join("codex-home"), receipt)?;
    for (name, member) in inventory {
        if let Some(expected) = member.junction {
            let actual = path.join(&name);
            ensure!(
                archive_location::linked(&fs::symlink_metadata(&actual)?)
                    && normalized(&actual.canonicalize()?) == normalized(&expected),
                "keeper Native home has a missing or changed shared asset"
            );
        } else if member.dir {
            if name != "." {
                files::stock_directory_identity(path, Path::new(&name))?;
            }
        } else {
            let input = files::open_archive_rollout(path, Path::new(&name))?;
            let (size, sha) = digest(input, io::sink(), member.size)?;
            ensure!(
                size == member.size && Some(sha.as_str()) == member.sha256.as_deref(),
                "keeper Native home file changed: {name}"
            );
        }
    }
    Ok(())
}

fn remove_stage(parent: &Path, stage: &Path) -> Result<()> {
    if !plain_directory(stage)? {
        return Ok(());
    }
    let _pin = files::pin_archive_directory(stage)?;
    ensure!(
        stage.canonicalize()?.parent() == Some(parent),
        "keeper stage escaped its Native parent"
    );
    // The pin prevents a replacement while it is inspected. Drop its handle
    // before removing the directory on Windows.
    drop(_pin);
    #[cfg(windows)]
    {
        let mut pending = vec![stage.to_owned()];
        while let Some(path) = pending.pop() {
            let metadata = fs::symlink_metadata(&path)?;
            if archive_location::linked(&metadata) {
                continue;
            }
            let mut permissions = metadata.permissions();
            if permissions.readonly() {
                permissions.set_readonly(false);
                fs::set_permissions(&path, permissions)?;
            }
            if metadata.is_dir() {
                for item in checked_operation!(DirectoryScan, fs::read_dir(path))? {
                    pending.push(item?.path());
                }
            }
        }
    }
    Ok(checked_operation!(BulkDelete, fs::remove_dir_all(stage))?)
}

pub(super) fn require_hot_for_delete(home: &Path, session: &CutexSessionRecord) -> Result<()> {
    let Some(native) = native_id(&session.cutex_session_id) else {
        return Ok(());
    };
    if !session.is_retired() {
        return Ok(());
    }
    let index = refresh_for_restore(home)?;
    if let Some(receipt) = index
        .receipts
        .get(&session.cutex_session_id)
        .filter(|receipt| retirement_matches(session, receipt))
    {
        let path = home.join(SOURCE).join(native);
        ensure!(
            plain_directory(&path)?,
            "keeper archive must be restored before permanent deletion"
        );
        verify_hot(
            home,
            &path,
            index
                .location
                .as_ref()
                .context("keeper archive location unavailable")?,
            receipt,
        )
        .context("keeper Native home is incomplete; preserve it before restoring the archive")?;
    }
    Ok(())
}

fn retirement_matches(session: &CutexSessionRecord, receipt: &Receipt) -> bool {
    session
        .retired_at
        .as_deref()
        .and_then(|at| chrono::DateTime::parse_from_rfc3339(at).ok())
        .map(|at| at.with_timezone(&chrono::Utc))
        == Some(receipt.archived_at)
}

pub(super) fn restore_at(home: &Path, session: &CutexSessionRecord) -> Result<()> {
    if !session.is_retired()
        || !crate::runtime::lifecycle::cutex_session_host_is_local(
            &session.host_id,
            &crate::platform::host::current_host_name(),
        )
    {
        return Ok(());
    }
    let Some(native) = native_id(&session.cutex_session_id) else {
        return Ok(());
    };
    let path = home.canonicalize()?.join(SOURCE).join(native);
    let matches = match session.explicit_launch.as_ref() {
        Some(contract) => normalized(&contract.native_home) == normalized(&path),
        None => session.app_server_thread_id() == Some(native),
    };
    if !matches {
        return Ok(());
    }
    let prior = index(home)?;
    if !prior.receipts.contains_key(&session.cutex_session_id)
        && archive_location::read(home)?.path.is_none()
    {
        return Ok(());
    }
    let _session = records::session_lock(home, &session.cutex_session_id)?;
    let hot = plain_directory(&path)?;
    let index = refresh_for_restore(home)?;
    if hot {
        if let Some(receipt) = index
            .receipts
            .get(&session.cutex_session_id)
            .filter(|receipt| retirement_matches(session, receipt))
        {
            verify_hot(
                home,
                &path,
                index
                    .location
                    .as_ref()
                    .context("keeper archive location unavailable")?,
                receipt,
            )
            .context(
                "keeper Native home is incomplete; preserve it before restoring the archive",
            )?;
        }
        return Ok(());
    }
    if session.explicit_launch.is_none() && !index.receipts.contains_key(&session.cutex_session_id)
    {
        return Ok(());
    }
    let receipt = index
        .receipts
        .get(&session.cutex_session_id)
        .context("keeper archive receipt unavailable")?;
    ensure!(
        retirement_matches(session, receipt),
        "keeper archive belongs to a different retirement"
    );
    restore_one(
        home,
        &path,
        index
            .location
            .as_ref()
            .context("keeper archive location unavailable")?,
        receipt,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NATIVE: &str = "11111111-1111-4111-8111-111111111111";
    const SESSION: &str = "cutex.11111111-1111-4111-8111-111111111111";
    const DATA: &[u8] = b"synthetic keeper history\n";

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            let directory =
                std::env::temp_dir().join(format!("keeper-{}", uuid::Uuid::new_v4().simple()));
            fs::create_dir(&directory).unwrap();
            Self(directory.canonicalize().unwrap())
        }

        fn prepare(
            &self,
            member: &str,
            expected: &[u8],
        ) -> (PathBuf, PathBuf, Receipt, CutexSessionRecord) {
            let home = self.0.join("home");
            fs::create_dir_all(home.join(SOURCE)).unwrap();
            let target = archive_location::validate(&home, &self.0.join("archive"), true).unwrap();
            fs::create_dir(target.join("light-agents")).unwrap();
            let path = home.join(SOURCE).join(NATIVE);
            let mut row = CutexSessionRecord::new(
                SESSION.into(),
                Some(NATIVE.into()),
                crate::platform::host::current_host_name(),
                home.to_string_lossy().into(),
                None,
            )
            .unwrap();
            row.archive_state = crate::session::model::CutexSessionArchiveState::Retired;
            row.retired_at = Some("2026-12-01T00:00:00Z".into());
            row.explicit_launch = Some(crate::agent_management::ExplicitLaunchContract {
                version: 4,
                migration_action_id: None,
                native_id: NATIVE.into(),
                native_home: path.clone(),
                bundle_manifest: home.join("unused.json"),
                bundle_sha256: crate::role_revision::sha256_bytes(b"synthetic"),
            });
            let archive_file = format!("{SESSION}.zip");
            let zip_path = target.join("light-agents").join(&archive_file);
            let mut zip = zip::ZipWriter::new(File::create(&zip_path).unwrap());
            let options = zip::write::SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Deflated);
            zip.start_file(format!("data/{member}"), options).unwrap();
            zip.write_all(DATA).unwrap();
            zip.start_file("inventory.json", options).unwrap();
            let stamp = 1_790_000_000_000_000_000u64;
            let directory =
                json!({"dir":true,"size":0,"modified":stamp,"created":stamp,"attributes":0});
            zip.write_all(&serde_json::to_vec(&json!({
                ".": directory, "sessions": directory, "empty": directory,
                (member): {"dir":false,"size":DATA.len(),"modified":stamp,"created":stamp,"attributes":0,
                    "sha256":format!("{:x}", Sha256::digest(expected))},
            })).unwrap()).unwrap();
            drop(zip.finish().unwrap());
            let receipt = Receipt {
                session_id: SESSION.into(),
                archived_at: row.retired_at.as_deref().unwrap().parse().unwrap(),
                executed_at: "2026-12-02T00:00:00Z".parse().unwrap(),
                original_path: path,
                file_count: 1,
                byte_count: DATA.len() as u64,
                sha256: digest(File::open(zip_path).unwrap(), io::sink(), u64::MAX)
                    .unwrap()
                    .1,
                archive_file,
            };
            let mut manifest = serde_json::to_vec(&receipt).unwrap();
            manifest.extend_from_slice(b"\n{\"incomplete\":");
            fs::write(target.join("manifest.jsonl"), manifest).unwrap();
            (home, target, receipt, row)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn keeper_archive_import_replay_and_resume_after_volume_loss() {
        let fixture = Fixture::new();
        let (home, archive, receipt, row) = fixture.prepare("sessions/rollout-fixture.jsonl", DATA);
        import_at(&home, &archive).unwrap();
        let index_path = home.join(INDEX);
        let first = fs::read(&index_path).unwrap();
        import_at(&home, &archive).unwrap();
        assert_eq!(fs::read(&index_path).unwrap(), first);
        assert_eq!(stats(&home).unwrap(), (1, DATA.len() as u64));
        let disconnected = fixture.0.join("disconnected");
        fs::rename(&archive, &disconnected).unwrap();
        import_at(&home, &archive).unwrap();
        assert!(restore_at(&home, &row).is_err());
        assert!(!receipt.original_path.exists());
        fs::rename(&disconnected, &archive).unwrap();
        let staged = home.join(SOURCE).join(format!(".keeper-restore-{NATIVE}"));
        files::create_archive_directory(&staged).unwrap();
        fs::write(
            staged.join("interrupted"),
            b"incomplete source from earlier attempt",
        )
        .unwrap();
        restore_at(&home, &row).unwrap();
        restore_at(&home, &row).unwrap();
        assert_eq!(
            fs::read(receipt.original_path.join("sessions/rollout-fixture.jsonl")).unwrap(),
            DATA
        );
        assert!(receipt.original_path.join("empty").is_dir());
        assert!(!staged.exists());
        assert!(archive
            .join("light-agents")
            .join(receipt.archive_file)
            .is_file());
    }

    #[test]
    fn keeper_archive_corruption_or_unsafe_name_keeps_original_placement_unpublished() {
        for (member, data) in [
            ("sessions/rollout-fixture.jsonl", b"wrong hash".as_slice()),
            ("sessions/../escaped", DATA),
        ] {
            let fixture = Fixture::new();
            let (home, archive, receipt, row) = fixture.prepare(member, data);
            import_at(&home, &archive).unwrap();
            assert!(restore_at(&home, &row).is_err());
            assert!(!receipt.original_path.exists());
            assert_eq!(fs::read_dir(home.join(SOURCE)).unwrap().count(), 0);
        }
        assert!(admit_size(100, 99).is_err());
        assert!(admit_size(100, 64 * 1024 * 1024 + 100).is_ok());
    }

    #[test]
    fn keeper_manifest_skips_bad_rows_and_keeps_newest_valid_receipt() {
        let fixture = Fixture::new();
        let (home, archive, receipt, row) = fixture.prepare("sessions/rollout-fixture.jsonl", DATA);
        let mut old = receipt.clone();
        old.executed_at -= chrono::Duration::hours(1);
        old.archive_file = format!("{SESSION}.{}.zip", "a".repeat(32));
        let mut invalid = receipt.clone();
        invalid.sha256 = "not-a-sha".into();
        let rows = [
            "not json".into(),
            serde_json::to_string(&receipt).unwrap(),
            serde_json::to_string(&invalid).unwrap(),
            serde_json::to_string(&old).unwrap(),
        ]
        .join("\n");
        fs::write(
            archive.join("manifest.jsonl"),
            format!("{rows}\n{{\"partial\":"),
        )
        .unwrap();
        import_at(&home, &archive).unwrap();
        assert_eq!(index(&home).unwrap().receipts[SESSION], receipt);
        assert_eq!(stats(&home).unwrap(), (1, DATA.len() as u64));
        assert_eq!(
            super::super::archive_jobs::storage_view(&home).unwrap()["archivedBytes"],
            DATA.len() as u64
        );
        restore_at(&home, &row).unwrap();
    }

    #[test]
    fn keeper_restore_uses_saved_index_when_configured_volume_changes_or_refresh_errors() {
        for malformed in [false, true] {
            let fixture = Fixture::new();
            let (home, archive, receipt, row) =
                fixture.prepare("sessions/rollout-fixture.jsonl", DATA);
            import_at(&home, &archive).unwrap();
            let replacement =
                archive_location::validate(&home, &fixture.0.join("replacement"), true).unwrap();
            let configured = if malformed {
                fs::write(
                    archive.join("manifest.jsonl"),
                    vec![0; MAX_MANIFEST as usize + 1],
                )
                .unwrap();
                &archive
            } else {
                fs::copy(
                    archive.join("manifest.jsonl"),
                    replacement.join("manifest.jsonl"),
                )
                .unwrap();
                &replacement
            };
            records::write(&home.join("archive-location-v1.json"),&json!({
                "path":configured, "binding":files::archive_directory_identity(configured).unwrap(),
            })).unwrap();
            assert!(refresh(&home).is_err());
            restore_at(&home, &row).unwrap();
            assert_eq!(index(&home).unwrap().location.unwrap().path, archive);
            assert_eq!(
                fs::read(receipt.original_path.join("sessions/rollout-fixture.jsonl")).unwrap(),
                DATA
            );
        }
    }

    #[test]
    fn keeper_partial_hot_directory_cannot_resume_or_be_permanently_deleted() {
        let fixture = Fixture::new();
        let (home, archive, receipt, row) = fixture.prepare("sessions/rollout-fixture.jsonl", DATA);
        import_at(&home, &archive).unwrap();
        files::create_archive_directory(&receipt.original_path).unwrap();
        fs::write(receipt.original_path.join("keep"), b"partial").unwrap();
        assert!(restore_at(&home, &row)
            .unwrap_err()
            .to_string()
            .contains("incomplete"));
        assert!(require_hot_for_delete(&home, &row)
            .unwrap_err()
            .to_string()
            .contains("incomplete"));
        assert_eq!(
            fs::read(receipt.original_path.join("keep")).unwrap(),
            b"partial"
        );
        assert!(archive
            .join("light-agents")
            .join(&receipt.archive_file)
            .exists());
    }

    #[test]
    fn keeper_and_daemon_archives_both_count_and_the_managed_rollout_restores_first() {
        use super::super::archive_transfer as transfer;
        let fixture = Fixture::new();
        let relative = Path::new("sessions/rollout-fixture.jsonl");
        let (home, archive, receipt, row) = fixture.prepare(relative.to_str().unwrap(), DATA);
        import_at(&home, &archive).unwrap();
        restore_at(&home, &row).unwrap();
        let source = &receipt.original_path;
        let (manifest, source_entry) = transfer::digest(source, relative).unwrap().unwrap();
        let job = uuid::Uuid::new_v4();
        let staged = records::archive_path(job, SESSION, "staged");
        let destination = records::archive_path(job, SESSION, "rollout.jsonl");
        let entry = transfer::stage(source, relative, &archive, &staged, &manifest).unwrap();
        let archive_entry =
            transfer::publish(&archive, &staged, &destination, &manifest, &entry).unwrap();
        records::save(
            &home,
            &records::Record {
                job,
                session_id: SESSION.into(),
                revision: row.durable_revision(),
                source_home: source.clone(),
                location: records::Location::bind(&home, &archive).unwrap(),
                manifest_hash: manifest.hash().unwrap(),
                manifest,
                source_entry,
                archive_entry,
                side: records::Side::Archive,
            },
        )
        .unwrap();
        fs::remove_file(source.join(relative)).unwrap();
        assert_eq!(
            super::super::archive_jobs::storage_view(&home).unwrap()["archivedBytes"],
            2 * DATA.len() as u64
        );
        records::restore_at(&home, &row).unwrap();
        assert_eq!(fs::read(source.join(relative)).unwrap(), DATA);
        assert_eq!(
            super::super::archive_jobs::storage_view(&home).unwrap()["archivedBytes"],
            DATA.len() as u64
        );
    }
}

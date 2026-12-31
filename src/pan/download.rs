use super::{provider::needs_auth, store::AUTH_LOCK};
use super::*;
use fs2::FileExt;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

mod range;
use range::{Outcome, Source};

const CHUNK: u64 = 8 * 1024 * 1024;
const MAX_CONNECTIONS: usize = 4;
const LINK_MAX_AGE: Duration = Duration::from_secs(8 * 3600 - 60);

fn download_connections(config: Option<&str>) -> usize {
    config
        .and_then(|value| value.parse().ok())
        .filter(|count| (1..=MAX_CONNECTIONS).contains(count))
        .unwrap_or(1)
}

struct Partial {
    file: fs::File,
    offset: u64,
    hash: Sha256,
}

impl Partial {
    fn open(mut file: fs::File, expected: u64) -> Result<Self> {
        let offset = file.metadata().map_err(Error::storage)?.len();
        if offset > expected {
            return Err(Error::new(
                "pan_source_changed",
                "Partial file exceeds expected length",
                false,
            ));
        }
        let hash = hash_prefix(&mut file, offset)?;
        Ok(Self { file, offset, hash })
    }

    fn append(
        &mut self,
        receive: impl FnOnce(&mut dyn FnMut(&[u8]) -> Result<()>) -> Result<Outcome>,
    ) -> Result<Outcome> {
        let mut bytes = 0u64;
        let mut hash = self.hash.clone();
        let result = receive(&mut |chunk| {
            self.file.write_all(chunk).map_err(Error::storage)?;
            hash.update(chunk);
            bytes += chunk.len() as u64;
            Ok(())
        });
        if matches!(result, Ok(Outcome::Complete)) {
            if let Err(error) = self.file.sync_data() {
                self.file.set_len(self.offset).map_err(Error::storage)?;
                return Err(Error::storage(error));
            }
            self.offset += bytes;
            self.hash = hash;
        } else {
            self.file.set_len(self.offset).map_err(Error::storage)?;
            self.file
                .seek(SeekFrom::Start(self.offset))
                .map_err(Error::storage)?;
            self.file.sync_data().map_err(Error::storage)?;
        }
        result
    }

    fn verify(mut self, expected: u64) -> Result<()> {
        self.file.sync_all().map_err(Error::storage)?;
        if self.file.metadata().map_err(Error::storage)?.len() != expected
            || hash_prefix(&mut self.file, expected)?.finalize() != self.hash.finalize()
        {
            return Err(Error::new(
                "pan_integrity_error",
                "Downloaded file failed integrity verification",
                false,
            ));
        }
        Ok(())
    }
}

fn hash_prefix(file: &mut fs::File, mut remaining: u64) -> Result<Sha256> {
    file.seek(SeekFrom::Start(0)).map_err(Error::storage)?;
    let mut hash = Sha256::new();
    let mut buf = [0u8; 128 * 1024];
    while remaining > 0 {
        let n = remaining.min(buf.len() as u64) as usize;
        file.read_exact(&mut buf[..n]).map_err(Error::storage)?;
        hash.update(&buf[..n]);
        remaining -= n as u64;
    }
    Ok(hash)
}
fn safe_name(name: &str) -> bool {
    let stem = name.split('.').next().unwrap_or("").to_ascii_uppercase();
    !name.is_empty()
        && name.len() <= 240
        && !name.ends_with([' ', '.'])
        && !name
            .chars()
            .any(|c| c.is_control() || "<>:\"/\\|?*".contains(c))
        && ![
            "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7",
            "COM8", "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
        ]
        .contains(&stem.as_str())
}
fn fingerprint(f: &File) -> String {
    format!("{}:{}:{}", f.id, f.size, f.modified_at)
}

pub(super) fn target_directory(target: &str) -> Result<PathBuf> {
    let target = PathBuf::from(target);
    if !target.is_absolute() {
        return Err(Error::invalid(
            "targetDir must be an absolute path on this host",
        ));
    }
    let target = target
        .canonicalize()
        .map_err(|_| Error::invalid("targetDir must be an existing directory"))?;
    if !target.is_dir() {
        return Err(Error::invalid("targetDir must be a directory"));
    }
    Ok(target)
}

pub(super) fn verify_target_directory(target: &str) -> Result<()> {
    let changed = || {
        Error::new(
            "pan_target_changed",
            "The download directory changed; restore it or start a new download",
            false,
        )
    };
    let metadata = fs::symlink_metadata(target).map_err(|_| changed())?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(changed());
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if metadata.file_attributes() & 0x400 != 0 {
            return Err(changed());
        }
    }
    let resolved = target_directory(target).map_err(|_| changed())?;
    if resolved
        .to_str()
        .map(crate::agent_management::strip_verbatim_prefix)
        .as_deref()
        != Some(target)
    {
        return Err(changed());
    }
    Ok(())
}
impl Service {
    pub fn start_download(
        self: &Arc<Self>,
        request_id: &str,
        remote: &str,
        target_dir: &str,
        caller: Caller,
    ) -> Result<Download> {
        if request_id.is_empty()
            || request_id.len() > 128
            || request_id.chars().any(char::is_control)
        {
            return Err(Error::invalid(
                "requestId must be 1 to 128 printable characters",
            ));
        }
        remote_path(remote)?;
        // Canonicalize only an existing directory: spelling aliases converge
        // for idempotency and no filesystem effects precede validation.
        let target = target_directory(target_dir)?;
        let target_dir = crate::agent_management::strip_verbatim_prefix(
            target
                .to_str()
                .ok_or_else(|| Error::invalid("targetDir is not Unicode"))?,
        )
        .to_string();
        if let Some(task) = self.request_task(&caller, request_id)? {
            return same_request(task, remote, &target_dir);
        }
        let connection_id = {
            let _account = self.lock(AUTH_LOCK)?;
            self.live_secrets()?
                .token
                .ok_or_else(|| needs_auth().at_stage("resolvePath"))?
                .connection_id
        };
        let f = self.meta(remote)?;
        if f.is_dir {
            return Err(Error::invalid(
                "Select a file; recursive directory downloads are not supported",
            ));
        }
        if !safe_name(&f.name) {
            return Err(Error::invalid(
                "The remote filename cannot be saved safely on this host",
            ));
        }
        let account = self.lock(AUTH_LOCK)?;
        if !self
            .live_secrets()?
            .token
            .is_some_and(|t| t.connection_id == connection_id)
        {
            return Err(needs_auth());
        }
        let id = uuid::Uuid::new_v4().to_string();
        let task = Download {
            id: id.clone(),
            request_id: request_id.into(),
            remote: remote.into(),
            target_dir: target_dir.clone(),
            target_path: String::new(),
            state: "queued".into(),
            downloaded_bytes: 0,
            total_bytes: Some(f.size),
            bytes_per_second: 0,
            caller,
            created_at: now(),
            updated_at: now(),
            error: None,
            fingerprint: fingerprint(&f),
        };
        let task = same_request(self.insert_task(task, &f.name)?, remote, &target_dir)?;
        drop(account);
        self.ensure_worker();
        Ok(task)
    }
    pub fn control(&self, id: &str, action: &str) -> Result<Download> {
        let mut error = None;
        let task = self.mutate(id, |t| {
            match (action, t.state.as_str()) {
                ("pause", "queued" | "downloading" | "paused") => t.state = "paused".into(),
                ("resume", "paused" | "failed" | "queued")
                    if !t
                        .error
                        .as_ref()
                        .is_some_and(|error| error.code == "pan_integrity_error") =>
                {
                    t.state = "queued".into();
                    t.error = None;
                }
                ("cancel", "queued" | "downloading" | "paused" | "failed" | "cancelled") => {
                    t.state = "cancelled".into()
                }
                _ => {
                    error = Some(Error::new(
                        "pan_invalid_state",
                        "This download does not support the requested transition",
                        false,
                    ))
                }
            }
            if t.state != "downloading" {
                t.bytes_per_second = 0;
            }
        })?;
        if let Some(e) = error {
            return Err(e);
        }
        Ok(task)
    }
    pub(super) fn ensure_worker(self: &Arc<Self>) {
        let path = self.root.join("worker.lock");
        if !path.exists() {
            match super::store::create_private(&path) {
                Ok(_) => {}
                Err(_) if path.exists() => {}
                Err(_) => return,
            }
        }
        let Ok(file) = OpenOptions::new().read(true).write(true).open(path) else {
            return;
        };
        if file.try_lock_exclusive().is_err() {
            return;
        }
        let service = self.clone();
        let _ = std::thread::Builder::new()
            .name("pan-download".into())
            .spawn(move || {
                let _worker_lock = file;
                // Only the lock holder may reclaim interrupted tasks. Another
                // process can read/control the DB but cannot reclaim live work.
                let result = (|| -> Result<()> {
                    loop {
                        let ids = service.interrupted_tasks()?;
                        if ids.is_empty() {
                            break;
                        }
                        for id in ids {
                            service.mutate(&id, |t| {
                                if t.state == "downloading" {
                                    t.state = "queued".into();
                                    t.bytes_per_second = 0;
                                }
                            })?;
                        }
                    }
                    loop {
                        let id = service.next_queued_task()?;
                        let Some(id) = id else { break };
                        if let Err(e) = service.transfer(&id) {
                            service.mutate(&id, |t| {
                                if t.state == "downloading" {
                                    let part = Path::new(&t.target_dir)
                                        .join(format!(".cutex-pan-{}.part", t.id));
                                    if verify_target_directory(&t.target_dir).is_ok() {
                                        if let Ok(meta) = fs::metadata(part) {
                                            t.downloaded_bytes = meta.len();
                                        }
                                    }
                                    t.state = "failed".into();
                                    t.error = Some(e);
                                    t.bytes_per_second = 0;
                                }
                            })?;
                        }
                    }
                    Ok(())
                })();
                // No provider data or URLs in diagnostics.
                if result.is_err() {
                    eprintln!("Pan download worker could not update its task store");
                }
            });
    }
    fn active(&self, id: &str) -> Result<bool> {
        Ok(self.task(id)?.state == "downloading")
    }
    fn transfer(&self, id: &str) -> Result<()> {
        let config = crate::config::env::var("CUTEX_PAN_DOWNLOAD_CONNECTIONS").ok();
        self.transfer_with_limits(id, download_connections(config.as_deref()), CHUNK)
    }
    pub(super) fn transfer_with_limits(
        &self,
        id: &str,
        connections: usize,
        chunk: u64,
    ) -> Result<()> {
        let task = self.task(id)?;
        let state = self.mutate(id, |t| {
            if t.state == "queued" {
                t.state = "downloading".into();
                t.error = None;
            }
        })?;
        if state.state != "downloading" {
            return Ok(());
        }
        verify_target_directory(&task.target_dir)?;
        let (meta, link) = self.metadata(&task.remote, Some("downloadLink"))?;
        if fingerprint(&meta) != task.fingerprint {
            return Err(Error::new(
                "pan_source_changed",
                "Remote file changed; start a new download",
                false,
            ));
        }
        verify_target_directory(&task.target_dir)?;
        let directory = super::target::Directory::open(&task.target_dir)?;
        let part = Path::new(&task.target_dir).join(format!(".cutex-pan-{}.part", task.id));
        if let Ok(m) = fs::symlink_metadata(&part) {
            #[cfg(windows)]
            {
                use std::os::windows::fs::MetadataExt;
                if m.file_attributes() & 0x400 != 0 {
                    return Err(Error::invalid("Part file is a reparse point"));
                }
            }
            if m.file_type().is_symlink() || !m.is_file() {
                return Err(Error::invalid("Part file is not a regular file"));
            }
        }
        let file = directory.open_part(
            part.file_name()
                .ok_or_else(|| Error::invalid("Invalid partial file name"))?,
        )?;
        let mut partial = Partial::open(file, meta.size)?;
        let initial = partial.offset;
        let started = Instant::now();
        self.mutate(id, |t| {
            t.downloaded_bytes = initial;
            t.total_bytes = Some(meta.size);
        })?;
        let agent = self.provider.transfer_agent()?;
        let mut link = link;
        let mut issued = Instant::now();
        let mut renewed_at = None;
        let mut expired = false;
        while partial.offset < meta.size && self.active(id)? {
            if expired || issued.elapsed() >= LINK_MAX_AGE {
                if renewed_at == Some(partial.offset) {
                    return Err(Error::new(
                        "pan_permission_denied",
                        "Baidu refused the refreshed download link",
                        false,
                    ));
                }
                renewed_at = Some(partial.offset);
                let (current, fresh) = self.metadata(&task.remote, Some("refreshDownloadLink"))?;
                if fingerprint(&current) != task.fingerprint {
                    return Err(Error::new(
                        "pan_source_changed",
                        "Remote file changed during download",
                        false,
                    ));
                }
                link = fresh;
                issued = Instant::now();
            }
            let token = self.access_token()?;
            let raw = link.as_deref().ok_or_else(|| {
                Error::new(
                    "pan_provider_error",
                    "Baidu returned no download link",
                    false,
                )
            })?;
            let url = self.provider.download_url(raw, Some(&token))?;
            let source = Source {
                agent: &agent,
                provider: &self.provider,
                url: &url,
                size: meta.size,
            };
            let outcome = self.transfer_batch(id, &source, &mut partial, connections, chunk)?;
            let speed = ((partial.offset - initial) as f64
                / started.elapsed().as_secs_f64().max(0.001)) as u64;
            self.mutate(id, |t| {
                t.downloaded_bytes = partial.offset;
                if t.state == "downloading" {
                    t.bytes_per_second = speed;
                }
            })?;
            match outcome {
                Outcome::Complete => expired = false,
                Outcome::Expired => expired = true,
                Outcome::Stopped => return Ok(()),
            }
        }
        if !self.active(id)? {
            return Ok(());
        }
        partial.verify(meta.size)?;
        let mut completion = Ok(());
        self.mutate(id, |t| {
            if t.state != "downloading" {
                return;
            }
            if let Err(error) = directory.verify() {
                completion = Err(error);
                return;
            }
            // Atomic, no-replace publication on the same filesystem. Even an
            // owner-created file racing this task is never overwritten.
            // A crash after publication but before SQLite commit can leave
            // both names for our own inode. Recognize that exact publication,
            // never merely an equal size/name, when recovering the task.
            let published = if Path::new(&task.target_path).exists()
                && same_file::is_same_file(&part, &task.target_path).unwrap_or(false)
            {
                Ok(())
            } else {
                fs::hard_link(&part, &task.target_path)
            };
            match published {
                Ok(()) => {
                    t.state = "completed".into();
                    t.downloaded_bytes = meta.size;
                    t.bytes_per_second = 0;
                }
                Err(e) => completion = Err(Error::storage(e)),
            }
        })?;
        completion?;
        if self.task(id)?.state == "completed" && directory.verify().is_ok() {
            let _ = fs::remove_file(part);
        }
        Ok(())
    }
    fn transfer_batch(
        &self,
        id: &str,
        source: &Source<'_>,
        partial: &mut Partial,
        connections: usize,
        chunk: u64,
    ) -> Result<Outcome> {
        let start = partial.offset;
        let end = (start + chunk).min(source.size) - 1;
        let read_front = |partial: &mut Partial| {
            partial.append(|consume| source.read(start, end, || self.active(id), consume))
        };
        if connections == 1 || end + 1 == source.size {
            return read_front(partial);
        }

        let stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let mut next = end + 1;
            let mut later = Vec::with_capacity(connections - 1);
            for _ in 1..connections {
                if next == source.size {
                    break;
                }
                let from = next;
                let to = (from + chunk).min(source.size) - 1;
                next = to + 1;
                let stop = &stop;
                later.push((
                    from,
                    scope.spawn(move || {
                        let mut data = Vec::with_capacity((to - from + 1) as usize);
                        let outcome = source.read(
                            from,
                            to,
                            || Ok(!stop.load(Ordering::Relaxed) && self.active(id)?),
                            |bytes| {
                                data.extend_from_slice(bytes);
                                Ok(())
                            },
                        )?;
                        Ok::<_, Error>((outcome, data))
                    }),
                ));
            }
            let result = (|| {
                let front = read_front(partial)?;
                if front != Outcome::Complete {
                    return Ok(front);
                }
                for (from, reader) in later {
                    // A CDN may serve a shorter valid range. Keep the
                    // contiguous prefix and request the gap in the next batch.
                    if from != partial.offset {
                        return Ok(Outcome::Complete);
                    }
                    let (outcome, data) = reader.join().map_err(|_| {
                        Error::new("pan_network_error", "Download range worker failed", true)
                    })??;
                    if outcome != Outcome::Complete {
                        return Ok(outcome);
                    }
                    if !self.active(id)? {
                        return Ok(Outcome::Stopped);
                    }
                    partial.append(|consume| {
                        consume(&data)?;
                        Ok(Outcome::Complete)
                    })?;
                }
                Ok(Outcome::Complete)
            })();
            stop.store(true, Ordering::Relaxed);
            result
        })
    }
}
fn same_request(task: Download, remote: &str, target: &str) -> Result<Download> {
    if task.remote != remote || task.target_dir != target {
        return Err(Error::new(
            "pan_request_conflict",
            "requestId was already used with different download parameters",
            false,
        ));
    }
    Ok(task)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn download_connections_are_opt_in_and_bounded() {
        for invalid in [None, Some(""), Some("0"), Some("5"), Some("bad")] {
            assert_eq!(download_connections(invalid), 1);
        }
        assert_eq!(download_connections(Some("2")), 2);
        assert_eq!(download_connections(Some("4")), 4);
    }

    #[test]
    fn download_integrity_checks_written_bytes_against_stream_hash() {
        let path =
            std::env::temp_dir().join(format!("cutex-pan-integrity-{}", uuid::Uuid::new_v4()));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        let mut partial = Partial::open(file, 4).unwrap();
        partial
            .append(|consume| {
                consume(b"good")?;
                Ok(Outcome::Complete)
            })
            .unwrap();
        partial.file.seek(SeekFrom::Start(0)).unwrap();
        partial.file.write_all(b"bad!").unwrap();
        assert_eq!(partial.verify(4).unwrap_err().code, "pan_integrity_error");
        fs::remove_file(path).unwrap();
    }
}

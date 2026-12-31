//! Freeze retained segments before decoding a replay. Rotation may rename or
//! unlink files, and the active file can grow, so never reopen a path or read
//! beyond the captured length after releasing the repository locks.
use super::*;

#[cfg(test)]
thread_local! {
    pub(super) static BEFORE_DECODE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const {std::cell::RefCell::new(None)};
    pub(super) static BEFORE_WAIT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const {std::cell::RefCell::new(None)};
    pub(super) static OPEN_FAILURE: std::cell::Cell<Option<i32>> = const {std::cell::Cell::new(None)};
    pub(super) static OPENED: std::cell::Cell<usize> = const {std::cell::Cell::new(0)};
    pub(super) static SCANS: std::cell::RefCell<Vec<bool>> = const {std::cell::RefCell::new(Vec::new())};
}

// Only errors interpreting journal bytes/structure may request repair.
// The application error (including blob handling) and OS error paths do not.
#[derive(Debug)]
pub(super) struct JournalDamage(pub(super) bool);
impl fmt::Display for JournalDamage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid journal data")
    }
}

pub(super) fn io_failure(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| cause.is::<std::io::Error>())
}

pub(super) fn journal_error(error: anyhow::Error, cold: bool) -> anyhow::Error {
    if io_failure(&error) {
        error
    } else {
        error.context(JournalDamage(cold))
    }
}

// Per repository, at most two cold searches/index builds and sixteen
// ordinary hot readers (at most four segments each). A blocked reader
// retries capture only after releasing BOTH repository locks. In particular
// it never holds a slot while asking a nested follower for another one.
pub(super) const WIDE: usize = 2;
#[derive(Default)]
pub(super) struct ReplayLimits {
    used: Mutex<[usize; 2]>,
    available: std::sync::Condvar,
}

#[derive(Debug, Clone, Copy)]
struct Busy(usize);
impl fmt::Display for Busy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("waiting for journal reader")
    }
}

struct Permit(Arc<ReplayLimits>, usize);
impl ReplayLimits {
    const CAPACITY: [usize; 2] = [16, WIDE];
    fn acquire(self: &Arc<Self>, wide: bool) -> anyhow::Result<Permit> {
        let kind = if wide { 1 } else { 0 };
        let mut used = self.used.lock().unwrap_or_else(|e| e.into_inner());
        if used[kind] >= Self::CAPACITY[kind] {
            return Err(anyhow::anyhow!("event replay capacity").context(Busy(kind)));
        }
        used[kind] += 1;
        Ok(Permit(self.clone(), kind))
    }
    fn wait(&self, kind: usize) {
        #[cfg(test)]
        if let Some(hook) = BEFORE_WAIT.take() {
            hook();
        }
        let used = self.used.lock().unwrap_or_else(|e| e.into_inner());
        drop(
            self.available
                .wait_while(used, |n| n[kind] >= Self::CAPACITY[kind])
                .unwrap_or_else(|e| e.into_inner()),
        );
    }
}
impl Drop for Permit {
    fn drop(&mut self) {
        self.0.used.lock().unwrap_or_else(|e| e.into_inner())[self.1] -= 1;
        self.0.available.notify_all();
    }
}

struct Segment {
    path: PathBuf,
    file: File,
}

struct Refresh {
    previous: Vec<JournalFileStamp>,
    previous_stream: Option<String>,
    // Extend an unchanged active segment or rebuild the hot window.
    extend: bool,
}

pub(super) struct Replay {
    snapshot: RepositorySnapshot,
    stamps: Vec<JournalFileStamp>,
    segments: Vec<Option<Segment>>,
    refresh: Option<Refresh>,
    start: Option<ReplayLocation>,
    initial: bool,
    // Declared after segments so all handles close before waking waiters.
    _permit: Permit,
}

impl EventRepository {
    pub(super) fn retry_replay<T>(
        &self,
        mut read: impl FnMut() -> Result<T, ReplayError>,
    ) -> Result<T, ReplayError> {
        let mut repaired = false;
        loop {
            let error = match read() {
                Err(ReplayError::Repository(error)) => error,
                other => return other,
            };
            // prepare_follow has already exhausted its own page retry.
            if error.is::<ReplayError>() {
                return Err(ReplayError::Repository(error));
            }
            if let Some(&Busy(kind)) = error.downcast_ref::<Busy>() {
                self.replay_limits.wait(kind);
                continue;
            }
            let Some(&JournalDamage(cold)) = error.downcast_ref::<JournalDamage>() else {
                return Err(ReplayError::Repository(error));
            };
            if repaired || io_failure(&error) {
                return Err(ReplayError::Repository(error));
            }
            // Verify current bytes under the retention fence. A stale
            // handle by itself must never authorize a reset.
            self.with_repository_lock(|repo| {
                let (_, reset) = repo.load_or_recover_state_with_locked(cold)?;
                repo.record_recovery_reset(reset)
            })?;
            repaired = true;
        }
    }

    // Called only inside the repository fence. Metadata and handles belong to
    // one committed tail. This is also the instant at which SSE registers.
    pub(super) fn capture_replay(&self, query: &ReplayQuery) -> Result<Replay, ReplayError> {
        if !(1..=1000).contains(&query.limit) {
            return Err(ReplayError::InvalidQuery(
                "event page limit must be between 1 and 1000".into(),
            ));
        }
        let initial = query
            .after
            .as_deref()
            .is_none_or(|value| value.is_empty() || value == "0");
        if !initial && query.stream_id.is_none() {
            return Err(ReplayError::InvalidQuery(
                "streamId is required with a nonzero after cursor".into(),
            ));
        }
        let (snapshot, reset) = self.load_snapshot_locked()?;
        self.record_recovery_reset(reset)?;
        let stream = &snapshot.state.stream_id;
        if let Some(requested) = &query.stream_id {
            if requested != stream {
                return Err(ReplayError::StreamChanged {
                    requested_stream_id: requested.clone(),
                    current_stream_id: stream.clone(),
                });
            }
        }
        let paths = self.read_paths();
        let stamps = self.current_stamps_locked(&paths)?;
        let active = stamps.len() - 1;
        let (refresh, start) = {
            let index = self
                .replay_index
                .lock()
                .map_err(|_| anyhow::anyhow!("poisoned replay index"))?;
            let same = index.stream_id.as_ref() == Some(stream);
            let unchanged = same && index.files == stamps;
            let extend = same
                && index.files.len() == stamps.len()
                && index.files[..active] == stamps[..active]
                && index.files[active].length < stamps[active].length
                && (index.files[active].length == 0
                    || index.files[active].first == stamps[active].first);
            let refresh = (!unchanged).then(|| Refresh {
                previous: index.files.clone(),
                previous_stream: index.stream_id.clone(),
                extend,
            });
            let start = if initial {
                stamps.iter().enumerate().find_map(|(file_index, stamp)| {
                    Some(ReplayLocation {
                        file_index,
                        next_offset: 0,
                        sequence: stamp.first.as_ref()?.sequence.saturating_sub(1),
                    })
                })
            } else if unchanged || extend {
                index.cursors.get(query.after.as_deref().unwrap()).copied()
            } else {
                None
            };
            (refresh, start)
        };
        let wide =
            refresh.is_some() || start.is_none_or(|pos| pos.file_index < self.options.hot_start());
        let permit = self.replay_limits.acquire(wide)?;
        let mut segments = Vec::with_capacity(stamps.len());
        for (slot, path) in paths.into_iter().enumerate() {
            let stamp = &stamps[slot];
            let reindex = refresh.as_ref().is_some_and(|r| {
                if r.extend {
                    slot == active
                } else {
                    slot >= self.options.hot_start()
                }
            });
            let needed = start.is_none_or(|pos| {
                slot == pos.file_index
                    || (slot > pos.file_index
                        && stamp.first.as_ref().is_some_and(|first| {
                            first.sequence <= pos.sequence.saturating_add(query.limit as u64 + 1)
                        }))
            });
            segments.push(if stamp.length > 0 && (reindex || needed) {
                #[cfg(test)]
                if let Some(code) = OPEN_FAILURE.take() {
                    return Err(anyhow::Error::from(std::io::Error::from_raw_os_error(code)).into());
                }
                let file = File::open(&path)
                    .with_context(|| format!("open frozen journal {}", path.display()))?;
                #[cfg(test)]
                OPENED.set(OPENED.get() + 1);
                Some(Segment { path, file })
            } else {
                None
            });
        }
        Ok(Replay {
            snapshot,
            stamps,
            segments,
            refresh,
            start,
            initial,
            _permit: permit,
        })
    }
}

impl Replay {
    pub(super) fn empty_page(&self, query: &ReplayQuery, repo: &EventRepository) -> EventPage {
        EventPage {
            contract_version: CONTRACT_VERSION,
            host_id: repo.host_id.clone(),
            stream_id: self.snapshot.state.stream_id.clone(),
            scope: EventPageScope {
                cutex_session_id: query.cutex_session_id.clone(),
            },
            events: Vec::new(),
            next_cursor: if self.initial {
                None
            } else {
                query.after.clone()
            },
            checkpoint: checkpoint_for_snapshot(&self.snapshot),
            scanned_count: 0,
            has_more: false,
        }
    }

    // No repository or index mutex during validation, index construction,
    // cursor search, event normalization, or reads from the journal.
    pub(super) fn read(
        mut self,
        repo: &EventRepository,
        query: &ReplayQuery,
    ) -> Result<EventPage, ReplayError> {
        #[cfg(test)]
        if let Some(hook) = BEFORE_DECODE.take() {
            hook();
        }
        let mut page = self.empty_page(query, repo);
        let hot = repo.options.hot_start();
        let cursor = query.after.as_deref().unwrap_or_default();
        if let Some(refresh) = self.refresh.take() {
            let added = self
                .index_updates(hot, &refresh)
                .map_err(|e| journal_error(e, false))?;
            if !self.initial && self.start.is_none() {
                self.start = added.get(cursor).copied();
            }
            // Another reader or writer may already have moved the index ahead.
            // This page is valid either way. Only install against the exact base.
            let mut index = repo
                .replay_index
                .lock()
                .map_err(|_| anyhow::anyhow!("poisoned replay index"))?;
            if index.stream_id == refresh.previous_stream && index.files == refresh.previous {
                if refresh.extend {
                    index.cursors.extend(added);
                } else {
                    index.cursors = added;
                }
                index.files = self.stamps.clone();
                index.stream_id = Some(page.stream_id.clone());
            }
        }
        if !self.initial && self.start.is_none() {
            let search = ByteSearch::new(
                format!(
                    "\"cursor\":{}",
                    serde_json::to_string(cursor).map_err(anyhow::Error::from)?
                )
                .into_bytes(),
            );
            for slot in (0..hot).rev() {
                let Some(segment) = &mut self.segments[slot] else {
                    continue;
                };
                let data = (&mut segment.file).take(self.stamps[slot].length);
                if let Some((event, next_offset)) =
                    find_cursor_in_file(&segment.path, data, &search, cursor)
                        .map_err(|e| journal_error(e, true))?
                {
                    self.start = Some(ReplayLocation {
                        file_index: slot,
                        sequence: event.sequence,
                        next_offset,
                    });
                    break;
                }
            }
        }
        let Some(start) = self.start else {
            if self.initial {
                return Ok(page);
            }
            return Err(ReplayError::CursorExpired {
                stream_id: page.stream_id,
                cursor: cursor.to_string(),
                earliest: self.snapshot.earliest.as_ref().map(retained_boundary),
                latest: self.snapshot.latest.as_ref().map(retained_boundary),
            });
        };
        if !self.initial {
            let segment = self
                .segments
                .get_mut(start.file_index)
                .and_then(Option::as_mut)
                .context("missing replay cursor segment")
                .context(JournalDamage(false))?;
            let event = segment
                .ending_at(start.next_offset, self.stamps[start.file_index].length)
                .map_err(|e| journal_error(e, start.file_index < hot))?;
            if event.cursor != cursor
                || event.sequence != start.sequence
                || event.stream_id != page.stream_id
            {
                return Err(anyhow::anyhow!("stale replay cursor location")
                    .context(JournalDamage(false))
                    .into());
            }
        }
        let last = self.scan_page(start, query, &mut page, repo)?;
        if let Some((cursor, pos)) = last.filter(|(_, pos)| pos.file_index < hot) {
            let mut index = repo
                .replay_index
                .lock()
                .map_err(|_| anyhow::anyhow!("poisoned replay index"))?;
            if index.stream_id.as_ref() == Some(&page.stream_id) && index.files == self.stamps {
                index.cursors.entry(cursor).or_insert(pos);
            }
        }
        Ok(page)
    }

    fn index_updates(
        &mut self,
        hot: usize,
        refresh: &Refresh,
    ) -> anyhow::Result<HashMap<String, ReplayLocation>> {
        let mut updates = HashMap::new();
        let start = if refresh.extend {
            self.stamps.len() - 1
        } else {
            hot
        };
        let mut sequence = self.snapshot.earliest.as_ref().map_or(1, |e| e.sequence);
        for (slot, stamp) in self.stamps.iter().enumerate() {
            if stamp.length == 0 {
                continue;
            }
            anyhow::ensure!(
                stamp.first.as_ref().is_some_and(|b| b.sequence == sequence),
                "journal segment gap"
            );
            let last = stamp.last.as_ref().context("missing retained boundary")?;
            if slot < start {
                sequence = last.sequence + 1;
                continue;
            }
            let segment = self.segments[slot]
                .as_mut()
                .context("missing hot segment")?;
            let mut offset = 0;
            if refresh.extend {
                let previous = &refresh.previous[slot];
                offset = previous.length;
                if offset > 0 {
                    let tail = segment.ending_at(offset, stamp.length)?;
                    anyhow::ensure!(
                        tail.stream_id == self.snapshot.state.stream_id
                            && previous.last.as_ref() == Some(&boundary_for_event(&tail)),
                        "journal changed at cached tail"
                    );
                    sequence = tail.sequence + 1;
                }
            }
            let path = segment.path.clone();
            let mut reader = segment.reader(offset, stamp.length)?;
            let mut line = Vec::new();
            while offset < stamp.length {
                let event = next_record(
                    &mut reader,
                    &path,
                    &mut line,
                    &mut offset,
                    &self.snapshot.state.stream_id,
                    sequence,
                )?;
                updates.entry(event.cursor).or_insert(ReplayLocation {
                    file_index: slot,
                    next_offset: offset,
                    sequence,
                });
                sequence += 1;
            }
            anyhow::ensure!(last.sequence + 1 == sequence, "journal segment changed");
        }
        anyhow::ensure!(
            sequence == self.snapshot.state.next_sequence,
            "frozen journal sequence mismatch"
        );
        Ok(updates)
    }

    fn scan_page(
        &mut self,
        start: ReplayLocation,
        query: &ReplayQuery,
        page: &mut EventPage,
        repo: &EventRepository,
    ) -> anyhow::Result<Option<(String, ReplayLocation)>> {
        let mut expected = start.sequence + 1;
        let mut last = None;
        let blobs = super::super::event_blobs::EventBlobStore::at(repo.root.join("event-blobs"));
        for (slot, segment) in self.segments.iter_mut().enumerate().skip(start.file_index) {
            let Some(segment) = segment else { continue };
            let mut offset = if slot == start.file_index {
                start.next_offset
            } else {
                0
            };
            let length = self.stamps[slot].length;
            let path = segment.path.clone();
            let mut reader = segment.reader(offset, length)?;
            let mut line = Vec::new();
            while offset < length {
                let mut event = next_record(
                    &mut reader,
                    &path,
                    &mut line,
                    &mut offset,
                    &page.stream_id,
                    expected,
                )
                .map_err(|e| journal_error(e, slot < repo.options.hot_start()))?;
                if page.scanned_count == query.limit {
                    page.has_more = true;
                    return Ok(last);
                }
                expected += 1;
                page.scanned_count += 1;
                page.next_cursor = Some(event.cursor.clone());
                last = Some((
                    event.cursor.clone(),
                    ReplayLocation {
                        file_index: slot,
                        next_offset: offset,
                        sequence: event.sequence,
                    },
                ));
                if query
                    .cutex_session_id
                    .as_ref()
                    .is_some_and(|id| id != &event.cutex_session_id)
                {
                    continue;
                }
                if let Some(native) = &mut event.native {
                    super::super::native_errors::annotate_notification(&mut native.message);
                    blobs.normalize(&event.cutex_session_id, &mut native.message)?;
                }
                if let Some(cutex) = &mut event.cutex {
                    blobs.normalize_cutex(&event.cutex_session_id, &mut cutex.params)?;
                }
                page.events.push(event);
            }
        }
        if expected != self.snapshot.state.next_sequence {
            return Err(anyhow::anyhow!("replay ended before captured tail")
                .context(JournalDamage(start.file_index < repo.options.hot_start())));
        }
        Ok(last)
    }
}

impl Segment {
    fn ending_at(&mut self, end: u64, length: u64) -> anyhow::Result<EventEnvelope> {
        anyhow::ensure!(end <= length, "cursor past captured tail");
        let bytes = complete_line_at(&mut self.file, &self.path, end)?
            .context("missing indexed cursor record")?;
        parse_record(&self.path, &bytes)
    }

    fn reader(
        &mut self,
        offset: u64,
        length: u64,
    ) -> anyhow::Result<BufReader<std::io::Take<&mut File>>> {
        anyhow::ensure!(offset <= length, "replay offset beyond frozen segment");
        self.file.seek(SeekFrom::Start(offset))?;
        Ok(BufReader::new((&mut self.file).take(length - offset)))
    }
}

fn next_record(
    reader: &mut impl BufRead,
    path: &Path,
    line: &mut Vec<u8>,
    offset: &mut u64,
    stream: &str,
    sequence: u64,
) -> anyhow::Result<EventEnvelope> {
    line.clear();
    let size = reader.read_until(b'\n', line)?;
    anyhow::ensure!(
        size != 0 && line.last() == Some(&b'\n'),
        "incomplete frozen journal record"
    );
    let event = parse_record(path, line)?;
    anyhow::ensure!(
        event.stream_id == stream && event.sequence == sequence,
        "expected journal stream {stream} sequence {sequence}, got {} sequence {}",
        event.stream_id,
        event.sequence
    );
    *offset += size as u64;
    Ok(event)
}

// Follow external commits in bounded chunks. Decoding can race another
// follower, a local append, a replacement subscription, or a stream reset.
// Publish only against the exact checkpoint that requested this work.
struct CatchUp {
    from: EventCheckpoint,
    stream: String,
    // None means that the requested prefix is no longer retained.
    rows: Option<Vec<(EventEnvelope, usize)>>,
}

impl EventRepository {
    fn prepare_follow(&self, from: EventCheckpoint) -> anyhow::Result<CatchUp> {
        const CHUNK: usize = 128;
        let query = ReplayQuery {
            stream_id: Some(from.stream_id.clone()),
            after: from.cursor.clone(),
            limit: CHUNK,
            cutex_session_id: None,
        };
        let page = match self.page(query) {
            Ok(page) => page,
            Err(ReplayError::StreamChanged { .. }) => self.page(ReplayQuery {
                limit: CHUNK,
                ..ReplayQuery::default()
            })?,
            Err(ReplayError::CursorExpired { stream_id, .. }) => {
                return Ok(CatchUp {
                    from,
                    stream: stream_id,
                    rows: None,
                })
            }
            Err(e) => return Err(e.into()),
        };
        // A subscriber created on an empty stream has no cursor to expire.
        // It still needs a resync if retention overtook its first follow.
        if page.stream_id == from.stream_id
            && page
                .events
                .first()
                .is_some_and(|e| e.sequence != from.sequence.saturating_add(1))
        {
            return Ok(CatchUp {
                from,
                stream: page.stream_id,
                rows: None,
            });
        }
        let rows = page
            .events
            .into_iter()
            .map(|event| {
                let bytes = super::super::event_blobs::encoded_len(&event);
                (event, bytes)
            })
            .collect();
        Ok(CatchUp {
            from,
            stream: page.stream_id,
            rows: Some(rows),
        })
    }

    fn offer_follow(&self, ready: &CatchUp) -> usize {
        let Some(rows) = &ready.rows else {
            // The existing lagged frame forces replay/resynchronization. Never
            // advance a subscriber silently over a retention gap.
            let mut subscribers = self.subscribers.lock().unwrap_or_else(|e| e.into_inner());
            for (_, lagged, _, wake, _, _) in subscribers.iter() {
                lagged.store(true, Ordering::SeqCst);
                wake.notify();
            }
            subscribers.clear();
            *self
                .live_checkpoint
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = None;
            return 0;
        };
        if rows.is_empty() && ready.stream != ready.from.stream_id {
            // Recovery may start a new, empty journal. The first real event
            // will tell the old SSE stream to reconnect.
            *self
                .live_checkpoint
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(EventCheckpoint {
                stream_id: ready.stream.clone(),
                sequence: 0,
                cursor: None,
            });
        }
        for (event, bytes) in rows {
            self.publish(event, Some(*bytes));
        }
        rows.len()
    }

    pub(super) fn with_live_boundary<T>(
        &self,
        action: impl FnOnce(&Self, StreamState, usize) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let mut action = Some(action);
        let mut ready: Option<CatchUp> = None;
        let mut count = 0;
        loop {
            let outcome = self.with_repository_lock(|repo| {
                let (state, reset) = repo.load_append_state_locked()?;
                repo.record_recovery_reset(reset)?;
                let checkpoint = || {
                    repo.live_checkpoint
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone()
                };
                if let Some(prepared) = &ready {
                    if state.stream_id == prepared.stream
                        && checkpoint().as_ref() == Some(&prepared.from)
                        && repo.has_live_subscribers()
                    {
                        count += repo.offer_follow(prepared);
                    }
                }
                if repo.has_live_subscribers() {
                    if let Some(from) = checkpoint() {
                        if from.stream_id != state.stream_id
                            || from.sequence.saturating_add(1) != state.next_sequence
                        {
                            return Ok(Err(from));
                        }
                    }
                }
                // Registration/commit and the decision that we are at the
                // tail are atomic with respect to every local and peer writer.
                action.take().expect("one boundary operation")(repo, state, count).map(Ok)
            })?;
            match outcome {
                Ok(result) => return Ok(result),
                Err(from) => ready = Some(self.prepare_follow(from)?),
            }
        }
    }
}

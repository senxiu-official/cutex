//! The adapter speaks only to the owning runtime connection. Never publish
//! these server requests to the owner's approval queue or the event journal.
use super::*;
use crate::app_server::{
    client::{AppServerEvent, AppServerHandle},
    manager::AppServerRuntimeEventContext as Binding,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{channel, Sender},
    OnceLock,
};

pub(crate) fn scope(session: &str) -> Result<Option<super::super::super::ProjectMemoryScope>> {
    let Some(row) = crate::session::store::shared_session_row(session)? else {
        return Ok(None);
    };
    if !row.memory_injection || row.runtime_backend.is_acp() {
        return Ok(None);
    }
    let snapshot = crate::memory::load_agent_management_directory()?;
    let Some(scope) = crate::memory::memory_scope_for_session(&snapshot, session)? else {
        return Ok(None);
    };
    if scope.dir != legacy_project_memory_dir(&scope.project_id)? {
        return Ok(None);
    }
    Ok(Some(scope))
}

/// Memory directory a runtime connection may declare as `cutexMemoryWriteV1`.
///
/// Several cutex processes connect to the same runtime (see
/// `app_server::single_writer`), and a Claude adapter refuses every memory
/// write while more than one connection claims the directory. On r350 a
/// member brought online through the Agent Bus kept a second claiming
/// connection for its whole lifetime, so all of its memory writes were
/// refused locally. Only the Management process (the single-writer owner
/// role) owns write evidence; launcher processes connect without it.
pub(crate) fn owned_scope_dir(owner_role: bool, session: &str) -> Option<PathBuf> {
    if !owner_role {
        return None;
    }
    scope(session).ok().flatten().map(|scope| scope.dir)
}

/// Why the host did not register a memory write call. `reason` keeps the wire
/// values adapters already read: `busy` and `memory_rewind_busy` are retried,
/// anything else ends that write. `code` names the actual cause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Refusal {
    reason: &'static str,
    code: &'static str,
}

impl Refusal {
    const REWIND: Self = Self { reason: "memory_rewind_busy", code: "memory_rewind_busy" };
    const fn busy(code: &'static str) -> Self {
        Self { reason: "busy", code }
    }
    const fn unavailable(code: &'static str) -> Self {
        Self { reason: "unavailable", code }
    }
    /// Lock contention is temporary; other storage failures are not.
    fn storage(error: &anyhow::Error, code: &'static str) -> Self {
        let contended = error.chain().any(|cause| {
            matches!(cause.downcast_ref::<rusqlite::Error>(),
                Some(rusqlite::Error::SqliteFailure(failure, _))
                    if matches!(failure.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked))
        });
        if contended { Self::busy("history_busy") } else { Self::unavailable(code) }
    }
    fn wire(self) -> Value {
        if self == Self::REWIND {
            return json!({"tracked":false,"reason":self.reason,"retryAfterMs":250});
        }
        let mut value = json!({"tracked":false,"verified":false,"reason":self.reason,"code":self.code});
        if self.reason == "busy" {
            value["retryAfterMs"] = json!(250);
        }
        value
    }
}

/// One log line per session and cause every [`REFUSAL_LOG_INTERVAL`], with the
/// number of identical refusals since the last line (adapters retry busy
/// refusals every 250 ms for up to 30 s).
const REFUSAL_LOG_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);
type RefusalLog = std::collections::HashMap<(String, &'static str), (std::time::Instant, u64)>;

fn refusal_log_line(log: &mut RefusalLog, session: &str, code: &'static str, now: std::time::Instant) -> Option<u64> {
    if log.len() >= 1024 {
        log.retain(|_, (at, _)| now.duration_since(*at) < REFUSAL_LOG_INTERVAL);
    }
    match log.get_mut(&(session.to_owned(), code)) {
        Some((at, suppressed)) if now.duration_since(*at) < REFUSAL_LOG_INTERVAL => {
            *suppressed += 1;
            None
        }
        Some((at, suppressed)) => {
            let earlier = std::mem::take(suppressed);
            *at = now;
            Some(earlier)
        }
        None => {
            log.insert((session.to_owned(), code), (now, 0));
            Some(0)
        }
    }
}

fn record_refusal(binding: &Binding, begin: bool, params: &Value, refusal: Refusal) {
    static LOG: OnceLock<std::sync::Mutex<RefusalLog>> = OnceLock::new();
    let session = &binding.cutex_session_id;
    let earlier = {
        let mut log = LOG.get_or_init(Default::default).lock().unwrap_or_else(|e| e.into_inner());
        refusal_log_line(&mut log, session, refusal.code, std::time::Instant::now())
    };
    let Some(earlier) = earlier else { return };
    // Only a valid topic name is echoed; the path itself is adapter input.
    let file = params["path"].as_str()
        .and_then(|path| Path::new(path).file_name()?.to_str())
        .filter(|name| topic(name).is_ok())
        .map(|name| format!(" file={name}"))
        .unwrap_or_default();
    let more = if earlier > 0 { format!(" (+{earlier} more since the last line)") } else { String::new() };
    eprintln!("memory write {} not registered for {session} generation {}: reason={} code={}{file}{more}",
        if begin { "begin" } else { "finish" }, binding.runtime_generation, refusal.reason, refusal.code);
}

fn rewinding_now(dir: &Path) -> bool {
    // A history that cannot be read is not evidence of a rewind.
    super::rewind::blocked(dir)
        || History::required(&MemoryStore::new(dir)).and_then(|h| h.rewinding()).unwrap_or(false)
}

/// Busy history refusals in a row for one write before it is refused for good.
/// Adapters retry a busy begin every 250 ms for up to 30 s, and every retry
/// waits up to the history's busy timeout on the single evidence worker; a
/// lock that persists would otherwise delay every other session's writes.
const HISTORY_BUSY_LIMIT: u32 = 3;

#[derive(Default)]
struct BusyStreaks(std::collections::HashMap<String, (u32, std::time::Instant)>);

impl BusyStreaks {
    fn settle(&mut self, key: String, outcome: std::result::Result<Value, Refusal>, now: std::time::Instant)
        -> std::result::Result<Value, Refusal> {
        if !matches!(outcome, Err(refusal) if refusal == Refusal::busy("history_busy")) {
            self.0.remove(&key);
            return outcome;
        }
        if self.0.len() >= 1024 {
            self.0.retain(|_, (_, at)| now.duration_since(*at) < std::time::Duration::from_secs(60));
        }
        let streak = self.0.entry(key.clone()).or_insert((0, now));
        *streak = (streak.0 + 1, now);
        if streak.0 < HISTORY_BUSY_LIMIT {
            return outcome;
        }
        self.0.remove(&key);
        Err(Refusal::unavailable("history_busy_repeated"))
    }
}

struct Job {
    directory: Option<PathBuf>,
    binding: Binding,
    active: Option<String>,
    handle: AppServerHandle,
    id: Value,
    begin: bool,
    params: Value,
    queued: std::time::Instant,
}
// A single FIFO preserves begin/end order. Limit data requests without
// dropping terminal events or blocking the app-server event consumer.
static REQUESTS: AtomicUsize = AtomicUsize::new(0);
enum Work {
    Request(Job),
    End {
        dir: PathBuf,
        session: String,
        thread: String,
        turn: String,
        generation: u64,
    },
}
pub(crate) fn completed(dir: &Path, b: &Binding, turn: &str) {
    let _ = worker().send(Work::End {
        dir: dir.to_owned(),
        session: b.cutex_session_id.clone(),
        thread: b.thread_id.clone(),
        turn: turn.into(),
        generation: b.runtime_generation,
    });
}
fn worker() -> &'static Sender<Work> {
    static QUEUE: OnceLock<Sender<Work>> = OnceLock::new();
    QUEUE.get_or_init(|| {
        let (tx, rx) = channel::<Work>();
        let _ = std::thread::Builder::new()
            .name("memory-write-evidence".into())
            .spawn(move || {
                let mut streaks = BusyStreaks::default();
                for work in rx {
                    let job=match work{
                        Work::Request(job)=>{REQUESTS.fetch_sub(1,Ordering::Relaxed); job},
                        Work::End{dir,session,thread,turn,generation}=>{
                            let _=(|| -> Result<()> {
                                if !dir.try_exists()? {return Ok(())}
                                let store=MemoryStore::new(dir);
                                let _guard=store.write_lock()?;
                                let h=History::required(&store)?;
                                h.end_turn(&session,&thread,&turn,generation)?;
                                Ok(())
                            })();
                            continue
                        }
                    };
                    let outcome = job.execute();
                    let result = streaks.settle(job.retry_key(), outcome, std::time::Instant::now())
                        .unwrap_or_else(|refusal| {
                        // A busy history is not reopened: that would hold this
                        // single worker for another busy timeout.
                        let rewinding = |dir: &Path| if refusal.code == "history_busy" {
                            super::rewind::blocked(dir)
                        } else {
                            rewinding_now(dir)
                        };
                        let refusal = if job.begin && refusal != Refusal::REWIND
                            && job.directory.as_deref().is_some_and(rewinding) {
                            Refusal::REWIND
                        } else {
                            refusal
                        };
                        record_refusal(&job.binding, job.begin, &job.params, refusal);
                        refusal.wire()
                    });
                    let _ = job.handle.respond_result(job.id, result);
                }
            });
        tx
    })
}
pub(crate) fn dispatch(
    event: &AppServerEvent,
    binding: &Binding,
    active: Option<String>,
    handle: &AppServerHandle,
    directory: Option<&Path>,
) -> bool {
    let AppServerEvent::ServerRequest(req) = event else {
        return false;
    };
    let begin = match req.method.as_str() {
        "cutex/memory/write/begin" => true,
        "cutex/memory/write/finish" => false,
        _ => return false,
    };
    let params = req.params.clone().unwrap_or(Value::Null);
    if begin && directory.is_some_and(super::rewind::blocked) {
        record_refusal(binding, begin, &params, Refusal::REWIND);
        let _ = handle.respond_result(req.id.clone(), Refusal::REWIND.wire());
        return true;
    }
    let job = Job {
        directory: directory.map(Path::to_path_buf),
        binding: binding.clone(),
        handle: handle.clone(),
        active,
        id: req.id.clone(),
        begin,
        params,
        queued: std::time::Instant::now(),
    };
    let reserved = REQUESTS
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
            (n < 64).then_some(n + 1)
        })
        .is_ok();
    if !reserved {
        // A full queue is load, never a rewind; adapters retry `busy`.
        record_refusal(binding, begin, &job.params, Refusal::busy("queue_full"));
        let _ = handle.respond_result(req.id.clone(), Refusal::busy("queue_full").wire());
    } else if let Err(std::sync::mpsc::SendError(work)) = worker().send(Work::Request(job)) {
        REQUESTS.fetch_sub(1, Ordering::Relaxed);
        if let Work::Request(job) = work {
            record_refusal(binding, begin, &job.params, Refusal::unavailable("worker_unavailable"));
        }
        let _ = handle.respond_result(req.id.clone(), Refusal::unavailable("worker_unavailable").wire());
    }
    true
}
impl Job {
    /// One write as the adapter retries it: the same call and path (begin) or
    /// write id (finish) in the same runtime occurrence.
    fn retry_key(&self) -> String {
        let field = |name: &str| self.params[name].as_str().unwrap_or_default().to_owned();
        serde_json::to_string(&[self.binding.cutex_session_id.clone(), self.binding.runtime_generation.to_string(),
            self.begin.to_string(), field("callId"), field("path"), field("writeId")]).unwrap_or_default()
    }

    fn execute(&self) -> std::result::Result<Value, Refusal> {
        let expired = || self.queued.elapsed().as_millis() >= 1800;
        if expired() {
            return Err(Refusal::busy("expired"));
        }
        let b = &self.binding;
        let session = &b.cutex_session_id;
        let p = &self.params;
        let field = |k: &str| {
            p[k].as_str()
                .filter(|s| !s.is_empty() && s.len() <= 512)
                .ok_or(Refusal::unavailable("bad_evidence"))
        };
        if field("threadId")? != b.thread_id {
            return Err(Refusal::unavailable("wrong_thread"));
        }
        if self.begin && self.active.as_deref() != Some(field("turnId")?) {
            return Err(Refusal::unavailable("wrong_turn"));
        }
        let scope = scope(session)
            .map_err(|e| Refusal::storage(&e, "scope_unavailable"))?
            .ok_or(Refusal::unavailable("no_scope"))?;
        if self.directory.as_deref() != Some(scope.dir.as_path()) {
            return Err(Refusal::unavailable("stale_project"));
        }
        let store = MemoryStore::new(&scope.dir);
        let outside = Refusal::unavailable("outside_scope");
        let path = Path::new(p["path"].as_str().ok_or(outside)?);
        let name = path.file_name().and_then(|f| f.to_str()).ok_or(outside)?;
        let file = topic(name).map_err(|_| outside)?;
        if !(path.is_absolute()
            && path == store.path(&file)
            && !path.components().any(|c| matches!(c, std::path::Component::ParentDir)))
        {
            return Err(outside);
        }
        let author = Author {
            session_id: session.clone(),
            thread_id: b.thread_id.clone(),
            turn_id: field("turnId")?.into(),
            call_id: field("callId")?.into(),
            runtime: b.runtime_backend.clone(),
        };
        let row = crate::session::store::shared_session_row(session)
            .map_err(|e| Refusal::storage(&e, "session_unavailable"))?
            .ok_or(Refusal::unavailable("missing_session"))?;
        if !row.memory_injection {
            return Err(Refusal::unavailable("no_scope"));
        }
        if row.runtime_generation != b.runtime_generation
            || row.app_server_thread_id() != Some(&b.thread_id)
        {
            return Err(Refusal::unavailable("stale_binding"));
        }
        let _lock = store.write_lock().map_err(|e| Refusal::storage(&e, "lock_unavailable"))?;
        if expired() {
            return Err(Refusal::busy("expired"));
        }
        let h = History::required(&store).map_err(|e| Refusal::storage(&e, "history_unavailable"))?;
        if self.begin {
            if h.rewinding().map_err(|e| Refusal::storage(&e, "history_unavailable"))? {
                return Err(Refusal::REWIND);
            }
            let operation = field("operation")?;
            if !matches!(operation, "create" | "update" | "delete") {
                return Err(Refusal::unavailable("bad_evidence"));
            }
            let pid = row
                .app_server_runtime
                .as_ref()
                .map(|r| r.pid)
                .or(row.runtime_pid)
                .filter(|p| *p != 0)
                .ok_or(Refusal::unavailable("missing_executor"))?;
            let id = h
                .begin_owned(pid, &store, name, &author, b.runtime_generation, operation, !p["subagentId"].is_null())
                .map_err(|e| Refusal::storage(&e, "history_write_failed"))?;
            Ok(json!({"tracked":true,"writeId":id}))
        } else {
            let write_id = field("writeId")?;
            let verified = h
                .finish(&store, name, &author, b.runtime_generation, write_id, p)
                .map_err(|e| Refusal::storage(&e, "history_write_failed"))?;
            store.reconcile_index_locked(false)
                .map_err(|e| Refusal::storage(&anyhow::Error::from(e), "index_failed"))?;
            Ok(json!({"tracked":true,"verified":verified}))
        }
    }
}

fn hash_matches(value: Option<&Value>, actual: Option<&str>) -> bool {
    match (actual, value) {
        (None, Some(Value::Null)) => true,
        (Some(hash), Some(Value::String(s))) => hash.strip_prefix("sha256:") == Some(s.as_str()),
        _ => false,
    }
}

impl History {
    // Age is not evidence that an SDK permission prompt has finished.
    // Only the bound root's terminal event ends an abandoned root call.
    pub(super) fn end_turn(
        &self,
        session: &str,
        thread: &str,
        turn: &str,
        generation: u64,
    ) -> Result<()> {
        self.db.execute("UPDATE memory_calls SET done=1,contested=1 WHERE project=? AND session=? AND thread=? AND turn=? AND generation=? AND done=0 AND subagent=0",
            params![self.key,session,thread,turn,i64::try_from(generation)?])?;
        Ok(())
    }
    pub(super) fn reap_stopped(&self, store: &MemoryStore) -> Result<()> {
        let mut q=self.db.prepare("SELECT c.id,c.file,e.pid,e.launched FROM memory_calls c JOIN memory_executors e ON c.id=e.id AND c.project=e.project WHERE c.project=? AND c.done=0")?;
        let leases = q
            .query_map([&self.key], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, u32>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(q);
        for (id, file, pid, launched) in leases {
            if super::rewind::stopped(pid, &launched) {
                self.db.execute("UPDATE memory_calls SET done=1,contested=1 WHERE project=? AND id=? AND done=0",params![self.key,id])?;
                if !self.pending(&file)? {
                    // A failed read must not block independent topics. The next
                    // reconcile retries it without attributing any bytes.
                    let _ = self.sync_file(store, &file);
                }
            }
        }
        Ok(())
    }
    #[cfg(test)]
    pub(super) fn begin(
        &self,
        store: &MemoryStore,
        file: &str,
        a: &Author,
        generation: u64,
        op: &str,
        sub: bool,
    ) -> Result<String> {
        self.begin_owned(std::process::id(), store, file, a, generation, op, sub)
    }
    pub(super) fn begin_owned(
        &self,
        pid: u32,
        store: &MemoryStore,
        file: &str,
        a: &Author,
        generation: u64,
        op: &str,
        sub: bool,
    ) -> Result<String> {
        ensure!(
            matches!(op, "create" | "update" | "delete"),
            "invalid operation"
        );
        if let Some(id)=self.db.query_row("SELECT id FROM memory_calls WHERE project=? AND file=? AND author=? AND generation=? AND done=0 AND retired_by IS NULL",
            params![self.key,file,serde_json::to_string(a)?,i64::try_from(generation)?],|r|r.get::<_,String>(0)).optional()?{
            return Ok(id)
        }
        let busy = self.pending(file)?;
        let head = if busy {
            self.head(file)?
        } else {
            self.sync_file(store, file)?
        };
        let op = if op == "create" && head.as_ref().is_some_and(|h| h.hash.is_some()) {
            "update"
        } else {
            op
        };
        let id = uid();
        let tx = self.db.unchecked_transaction()?;
        if busy {
            tx.execute(
                "UPDATE memory_calls SET contested=1 WHERE project=? AND file=? AND done=0",
                params![self.key, file],
            )?;
        }
        // First observed write gives a turn its durable instance. A reconnect
        // preserves it. Reusing a retired turn number allocates another one.
        tx.execute("INSERT INTO memory_calls(id,project,file,session,thread,turn,call_id,generation,author,operation,head,started,contested,subagent,instance)
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,
              COALESCE((SELECT instance FROM memory_calls WHERE project=?2 AND session=?4 AND thread=?5 AND turn=?6 AND retired_by IS NULL LIMIT 1),?1))",
            params![id,self.key,file,a.session_id,a.thread_id,a.turn_id,a.call_id,i64::try_from(generation)?,serde_json::to_string(a)?,op,head.map(|h|h.id),Utc::now().timestamp(),busy||sub,sub])?;
        tx.execute(
            "INSERT INTO memory_executors(project,id,pid,launched) VALUES(?,?,?,?)",
            params![
                self.key,
                id,
                pid,
                super::rewind::executor_identity(pid)?
            ],
        )?;
        tx.commit()?;
        Ok(id)
    }
    pub(super) fn finish(
        &self,
        store: &MemoryStore,
        file: &str,
        a: &Author,
        generation: u64,
        id: &str,
        p: &Value,
    ) -> Result<bool> {
        let (head,op,contested,done,verified):(Option<String>,String,bool,bool,bool)=self.db.query_row(
            "SELECT head,operation,contested,done,verified FROM memory_calls WHERE project=? AND id=? AND file=? AND generation=? AND author=?",
            params![self.key,id,file,i64::try_from(generation)?,serde_json::to_string(a)?],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
        if done {
            return Ok(verified);
        }
        let old = self.head(file)?;
        let before = old.as_ref().and_then(|h| h.hash.as_deref());
        let new = image(store, file)?;
        let hash = new.hash();
        let kind = match (before.is_some(), hash.is_some()) {
            (true, true) => "update",
            (true, false) => "delete",
            _ => "create",
        };
        let verified = !contested
            && p["outcome"] == "verified"
            && kind == op
            && before != hash.as_deref()
            && old.as_ref().map(|h| &h.id) == head.as_ref()
            && hash_matches(p.get("beforeSha256"), before)
            && hash_matches(p.get("afterSha256"), hash.as_deref());
        let tx = self.db.unchecked_transaction()?;
        ensure!(tx.execute(
            "UPDATE memory_calls SET done=1,verified=? WHERE project=? AND id=? AND done=0 AND retired_by IS NULL",
            params![verified, self.key, id],
        )?==1,"stale binding");
        let version = if before != hash.as_deref() {
            self.append(
                file,
                &new,
                if verified { "verified" } else { "candidate" },
                Some(a),
                None,
            )?
        } else if !new.matches(old.as_ref()) {
            // Same bytes with a changed identity are a barrier, never a verified write.
            self.append(file, &new, "candidate", Some(a), None)?
        } else {
            tx.commit()?;
            return Ok(false);
        };
        tx.execute("UPDATE memory_versions SET instance=(SELECT instance FROM memory_calls WHERE id=?) WHERE id=?",params![id,version])?;
        tx.commit()?;
        Ok(verified)
    }
}

#[cfg(test)]
mod refusal_tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn launcher_processes_never_claim_memory_write_evidence() {
        // Agent Bus and other launchers connect without `cutexMemoryWriteV1`,
        // so the adapter keeps a single owner (Management).
        assert_eq!(owned_scope_dir(false, "cutex.any"), None);
    }

    #[test]
    fn refusals_keep_the_wire_reasons_adapters_retry() {
        // Unchanged rewind shape; adapters r76+ retry it.
        assert_eq!(Refusal::REWIND.wire(), json!({"tracked":false,"reason":"memory_rewind_busy","retryAfterMs":250}));
        let busy = Refusal::busy("queue_full").wire();
        assert_eq!(busy["reason"], "busy");
        assert_eq!(busy["code"], "queue_full");
        assert_eq!(busy["retryAfterMs"], 250);
        assert_eq!(busy["tracked"], false);
        let unavailable = Refusal::unavailable("stale_binding").wire();
        assert_eq!(unavailable["reason"], "unavailable");
        assert_eq!(unavailable["code"], "stale_binding");
        assert_eq!(unavailable["verified"], false);
        assert!(unavailable.get("retryAfterMs").is_none());
    }

    #[test]
    fn only_lock_contention_counts_as_busy() {
        let busy = rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY), None);
        let locked = rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_LOCKED), None);
        let corrupt = rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT), None);
        assert_eq!(Refusal::storage(&anyhow::Error::new(busy).context("open"), "history_unavailable"), Refusal::busy("history_busy"));
        assert_eq!(Refusal::storage(&anyhow::Error::new(locked), "history_unavailable"), Refusal::busy("history_busy"));
        assert_eq!(Refusal::storage(&anyhow::Error::new(corrupt), "history_unavailable"), Refusal::unavailable("history_unavailable"));
        assert_eq!(Refusal::storage(&anyhow::anyhow!("unsafe_memory_link"), "lock_unavailable"), Refusal::unavailable("lock_unavailable"));
    }

    #[test]
    fn unreadable_history_is_not_reported_as_a_rewind() {
        // An unreadable history used to turn every failed begin into
        // `memory_rewind_busy`. A directory outside any project has no history.
        let dir = std::env::temp_dir().join(format!("cutex-memory-refusal-{}", std::process::id()));
        assert!(!rewinding_now(&dir));
    }

    #[test]
    fn refusal_log_is_rate_limited_per_session_and_cause() {
        let mut log = RefusalLog::new();
        let t0 = Instant::now();
        assert_eq!(refusal_log_line(&mut log, "s1", "queue_full", t0), Some(0));
        assert_eq!(refusal_log_line(&mut log, "s1", "queue_full", t0 + Duration::from_secs(1)), None);
        assert_eq!(refusal_log_line(&mut log, "s1", "queue_full", t0 + Duration::from_secs(2)), None);
        // Another session or cause logs at once.
        assert_eq!(refusal_log_line(&mut log, "s2", "queue_full", t0 + Duration::from_secs(2)), Some(0));
        assert_eq!(refusal_log_line(&mut log, "s1", "expired", t0 + Duration::from_secs(2)), Some(0));
        // The next line reports what was suppressed.
        assert_eq!(refusal_log_line(&mut log, "s1", "queue_full", t0 + REFUSAL_LOG_INTERVAL), Some(2));
        assert_eq!(refusal_log_line(&mut log, "s1", "queue_full", t0 + REFUSAL_LOG_INTERVAL * 2), Some(0));
    }

    /// r48-review P3-1: a busy history ends one write after a few retries
    /// instead of holding the shared worker for the adapter's whole 30 s.
    #[test]
    fn repeated_busy_history_ends_that_write() {
        let busy = || Err(Refusal::busy("history_busy"));
        let mut streaks = BusyStreaks::default();
        let t0 = Instant::now();
        assert_eq!(streaks.settle("a".into(), busy(), t0), busy());
        // Other writes neither count nor reset this one.
        assert_eq!(streaks.settle("b".into(), busy(), t0), busy());
        assert_eq!(streaks.settle("c".into(), Ok(json!({"tracked":true})), t0), Ok(json!({"tracked":true})));
        assert_eq!(streaks.settle("a".into(), busy(), t0), busy());
        assert_eq!(streaks.settle("a".into(), busy(), t0), Err(Refusal::unavailable("history_busy_repeated")));
        assert_eq!(Refusal::unavailable("history_busy_repeated").wire()["reason"], "unavailable");
        // A new streak after that, and any other outcome resets it.
        assert_eq!(streaks.settle("a".into(), busy(), t0), busy());
        assert_eq!(streaks.settle("b".into(), Err(Refusal::busy("expired")), t0), Err(Refusal::busy("expired")));
        assert_eq!(streaks.settle("b".into(), busy(), t0), busy());
        assert_eq!(streaks.settle("b".into(), busy(), t0), busy());
    }
}

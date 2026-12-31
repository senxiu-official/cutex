//! Claude checkpoints can include absolute paths outside the workspace.
//! The persistent window blocks cooperating writers without holding a
//! directory lock over an SDK request. Only version references are retained.
#[cfg(target_os = "linux")]
#[path = "linux_writer.rs"]
mod linux_writer;
use super::restore::Choice;
use super::*;
use std::sync::{LazyLock, Mutex};

#[derive(Default)]
struct Access {
    legacy: usize,
    rewind: bool,
}
static ACCESS: LazyLock<Mutex<BTreeMap<PathBuf, Access>>> = LazyLock::new(Default::default);
pub(crate) fn blocked(dir: &Path) -> bool {
    ACCESS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(dir)
        .is_some_and(|a| a.rewind)
}
pub(crate) struct Peer {
    dir: PathBuf,
    rewind: bool,
}
impl Peer {
    pub(crate) fn register(dir: Option<&Path>, supported: bool) -> Result<Option<Self>> {
        let Some(dir) = dir.filter(|_| !supported) else {
            return Ok(None);
        };
        let mut map = ACCESS.lock().unwrap_or_else(|e| e.into_inner());
        let a = map.entry(dir.to_owned()).or_default();
        ensure!(!a.rewind, "memory_rewind_busy");
        a.legacy += 1;
        let lease = Self {
            dir: dir.to_owned(),
            rewind: false,
        };
        drop(map);
        // Take the local reservation first, but never hold ACCESS over I/O.
        if dir.try_exists()? {
            let store = MemoryStore::new(dir);
            ensure!(
                !History::required(&store)?.rewinding()?,
                "memory_rewind_busy"
            );
        }
        Ok(Some(lease))
    }
    fn reserve(dir: &Path) -> Result<Self> {
        let mut map = ACCESS.lock().unwrap_or_else(|e| e.into_inner());
        let a = map.entry(dir.to_owned()).or_default();
        ensure!(!a.rewind && a.legacy == 0, "memory_rewind_unavailable");
        a.rewind = true;
        Ok(Self {
            dir: dir.to_owned(),
            rewind: true,
        })
    }
}
impl Drop for Peer {
    fn drop(&mut self) {
        let mut map = ACCESS.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(a) = map.get_mut(&self.dir) {
            if self.rewind {
                a.rewind = false
            } else {
                a.legacy -= 1
            }
            if !a.rewind && a.legacy == 0 {
                map.remove(&self.dir);
            }
        }
    }
}

pub(crate) struct Window {
    _lease: Peer,
    store: MemoryStore,
    key: String,
    pub(crate) action: String,
    files: BTreeMap<String, String>,
}

impl History {
    pub(super) fn rewinding(&self) -> Result<bool> {
        // A transport deadline does not prove that the SDK stopped writing.
        Ok(self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM memory_rewinds WHERE project=? AND result IS NULL)",
            [&self.key],
            |r| r.get(0),
        )?)
    }
    pub(super) fn unsettled(&self) -> Result<Vec<Value>> {
        let mut q=self.db.prepare("WITH windows AS (
            SELECT r.action,r.files,r.result,r.session,r.started,e.pid,e.launched
            FROM memory_rewinds r LEFT JOIN memory_executors e ON e.project=r.project AND e.id=r.action
            WHERE r.project=?1 AND (r.result IS NULL OR json_extract(r.result,'$.status')='pending')
            ORDER BY r.result IS NULL DESC,r.started DESC,r.action LIMIT 20
        ), legacy AS (
            SELECT c.id,c.session,c.started FROM memory_calls c WHERE c.project=?1 AND c.done=0
            AND NOT EXISTS (SELECT 1 FROM memory_executors e WHERE e.project=c.project AND e.id=c.id)
            ORDER BY c.started DESC,c.id LIMIT 20
        ), combined AS (
            SELECT action,files,result,session,started,pid,launched
            FROM windows UNION ALL
            SELECT id,'{}',NULL,session,started,NULL,NULL
            FROM legacy
        )
        SELECT action,files,result,session,started,pid,launched
        FROM combined ORDER BY result IS NULL DESC,started DESC,action LIMIT 20")?;
        let mut rows = q.query([&self.key])?;
        let mut out = vec![];
        while let Some(row) = rows.next()? {
            let files: BTreeMap<String, String> = serde_json::from_str(&row.get::<_, String>(1)?)?;
            let result = row
                .get::<_, Option<String>>(2)?
                .map(|s| serde_json::from_str::<Value>(&s))
                .transpose()?;
            let uncertain = result.as_ref().and_then(|r| r["uncertain"].as_array());
            let refs = files
                .iter()
                .filter(|(f, _)| {
                    uncertain
                        .is_none_or(|names| names.iter().any(|n| n.as_str() == Some(f.as_str())))
                })
                .map(|(f, id)| json!({"file":f,"snapshotVersionId":id}))
                .collect::<Vec<_>>();
            let started = chrono::DateTime::<Utc>::from_timestamp(row.get(4)?, 0);
            let pid: Option<u32> = row.get(5)?;
            let launched: Option<String> = row.get(6)?;
            let reason = if result.is_none() && pid.is_none() && launched.is_none() {
                "memory_rewind_missing_executor"
            } else if result.is_none() {
                "memory_rewind_outcome_unknown"
            } else {
                "memory_rewind_pending"
            };
            let writer_stopped = if result
                .as_ref()
                .is_some_and(|r| r["ownerConfirmedStopped"] == true && r["writerVerified"] != false)
            {
                Some(true)
            } else {
                writer_status(pid, launched.as_deref())
            };
            let mut entry = json!({"actionId":row.get::<_,String>(0)?,"files":refs,"result":result,
                "sessionId":row.get::<_,String>(3)?,"reason":reason,"writerStopped":writer_stopped});
            if let Some(at) = started {
                entry["startedAt"] = json!(at);
            }
            out.push(entry);
        }
        Ok(out)
    }
}

fn names(store: &MemoryStore) -> Result<BTreeSet<String>> {
    let mut files = BTreeSet::new();
    for entry in fs::read_dir(store.dir())? {
        let entry = entry?;
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if topic(&name).is_ok() {
            ensure!(
                is_regular(&fs::symlink_metadata(entry.path())?),
                "unsafe_memory_link"
            );
            files.insert(name);
        }
    }
    Ok(files)
}
impl Window {
    #[cfg(test)]
    pub(crate) fn start(session: &str, dir: &Path) -> Result<Self> {
        Self::start_for_process(session, dir, std::process::id())
    }
    pub(crate) fn start_for_process(session: &str, dir: &Path, pid: u32) -> Result<Self> {
        ensure!(pid != 0, "memory_rewind_unavailable");
        let lease = Peer::reserve(dir)?;
        let store = MemoryStore::new(dir);
        let _guard = store.write_lock()?;
        let h = History::required(&store)?;
        ensure!(!h.rewinding()?, "memory_rewind_busy");
        ensure!(
            !h.db.query_row(
                "SELECT EXISTS(SELECT 1 FROM memory_calls WHERE project=? AND done=0)",
                [&h.key],
                |r| r.get::<_, bool>(0)
            )?,
            "in_flight"
        );
        let (view, _) = store.reconcile_index_locked(false)?;
        ensure!(index::is_current(&view), "index_failed");
        let mut files = BTreeMap::new();
        for name in names(&store)? {
            let current = h.head(&name)?.context("memory_conflict")?;
            ensure!(
                read_image(&store.path(&topic(&name)?), None)?.matches(Some(&current)),
                "memory_conflict"
            );
            ensure!(
                current.hash.is_some() && h.body(Some(&current.id))?.is_some(),
                "missing_evidence"
            );
            files.insert(name, current.id);
        }
        let action = uid();
        let tx = h.db.unchecked_transaction()?;
        tx.execute(
            "INSERT INTO memory_rewinds(project,action,session,started,files) VALUES(?,?,?,?,?)",
            params![
                h.key,
                action,
                session,
                Utc::now().timestamp(),
                serde_json::to_string(&files)?
            ],
        )?;
        tx.execute(
            "INSERT INTO memory_executors(project,id,pid,launched) VALUES(?,?,?,?)",
            params![h.key, action, pid, executor_identity(pid)?],
        )?;
        tx.commit()?;
        Ok(Self {
            store,
            key: h.key,
            action,
            files,
            _lease: lease,
        })
    }

    pub(crate) fn cancel(&self) -> Result<()> {
        let h = History::required(&self.store)?;
        h.db.execute(
            "DELETE FROM memory_rewinds WHERE project=? AND action=? AND result IS NULL",
            params![self.key, self.action],
        )?;
        Ok(())
    }
    pub(crate) fn finish(&self, after: &Value) -> Result<Value> {
        let _guard = self.store.write_lock()?;
        let h = History::required(&self.store)?;
        ensure!(h.key==self.key && h.rewinding()? && h.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM memory_rewinds WHERE project=? AND action=? AND result IS NULL)",
            params![self.key,self.action],|r|r.get::<_,bool>(0))?,"memory_plan_changed");
        ensure!(after["actionId"] == self.action, "memory_rewind_busy");
        let mut files = names(&self.store)?;
        files.extend(self.files.keys().cloned());
        let complete = after["actionId"] == self.action
            && after["complete"] == true
            && after["files"].is_object();
        if let Some(proofs) = after["files"].as_object() {
            files.extend(proofs.keys().filter(|k| topic(k).is_ok()).cloned());
        }
        let mut uncertain = Vec::new();
        for file in files {
            if !complete || self.restore(&h, &file, &after["files"][&file]).is_err() {
                uncertain.push(file);
            }
        }
        let mut result = json!({"actionId":self.action,"status":if complete && uncertain.is_empty(){"protected"}else{"pending"},
            "uncertain":uncertain,"externalWritesGuaranteed":false});
        h.db.execute(
            "UPDATE memory_rewinds SET result=? WHERE project=? AND action=?",
            params![result.to_string(), self.key, self.action],
        )?;
        if !self
            .store
            .reconcile_index_locked(false)
            .is_ok_and(|(v, _)| index::is_current(&v))
        {
            result["status"] = json!("pending");
            result["indexUpdated"] = json!(false);
            h.db.execute(
                "UPDATE memory_rewinds SET result=? WHERE project=? AND action=?",
                params![result.to_string(), self.key, self.action],
            )?;
        }
        Ok(result)
    }

    fn restore(&self, h: &History, file: &str, proof: &Value) -> Result<()> {
        let current = read_image(&self.store.path(&topic(file)?), None)?;
        let original = self.files.get(file);
        let mut head = h.head(file)?;
        ensure!(
            head.as_ref().filter(|v| v.hash.is_some()).map(|v| &v.id) == original
                && !h.pending(file)?,
            "memory_conflict"
        );
        if current.matches(head.as_ref()) {
            return Ok(());
        }
        let hash = current.hash();
        ensure!(
            match hash.as_deref() {
                Some(d) => d.strip_prefix("sha256:") == proof.as_str(),
                None => proof.is_null(),
            },
            "memory_conflict"
        );
        if head.is_none() {
            h.append(file, &Image::default(), "baseline", None, None)?;
            head = h.head(file)?;
        }
        let head = head.context("missing_evidence")?;
        if head.hash == hash {
            h.db.execute(
                "UPDATE memory_versions SET stamp=? WHERE project=? AND id=?",
                params![current.stamp, h.key, head.id],
            )?;
            return Ok(());
        }
        let choice = Choice {
            id: uid(),
            file: file.into(),
            head: head.id,
            target: original.cloned(),
            forget: false,
        };
        h.apply(
            &self.store,
            &choice,
            &format!("guard:{}:{}", self.action, file),
            &self.action,
            &[],
            Some(&current),
        )
        .map(|_| ())
    }
}

// The owner also verifies SDK descendants are quiescent. The adapter PID
// alone can disprove that the window is safe, never authorize a restore.
pub(crate) fn release(
    store: &MemoryStore,
    action: &str,
    confirmed: bool,
    acknowledge_unverified: bool,
) -> Result<Value> {
    ensure!(confirmed, "memory_rewind_busy");
    let _guard = store.lock_before_recovery()?;
    let h = History::required(store)?;
    let window:Option<(Option<String>,Option<u32>,Option<String>)>=h.db.query_row(
        "SELECT r.result,e.pid,e.launched FROM memory_rewinds r LEFT JOIN memory_executors e ON e.id=r.action AND e.project=r.project WHERE r.project=? AND r.action=?",
        params![h.key,action],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    if let Some((Some(result), _, _)) = &window {
        let saved: Value = serde_json::from_str(result)?;
        ensure!(
            saved["writerVerified"] != false || acknowledge_unverified,
            "memory_rewind_busy"
        );
        return Ok(saved);
    }
    if window.is_none() {
        if let Some(saved) = h.replay(&format!("legacy-call:{action}"), "legacy-call")? {
            ensure!(acknowledge_unverified, "memory_rewind_busy");
            return Ok(saved);
        }
    }
    History::recover(store).context("memory_history_unavailable")?;
    let Some((_, pid, launched)) = window else {
        return h.release_legacy_call(store, action, acknowledge_unverified);
    };
    let verified = writer_status(pid, launched.as_deref()) == Some(true);
    ensure!(
        verified || (acknowledge_unverified && pid.is_none() && launched.is_none()),
        "memory_rewind_busy"
    );
    let result = json!({"status":"pending","actionId":action,"ownerConfirmedStopped":true,"writerVerified":verified,"externalWritesGuaranteed":false});
    ensure!(
        h.db.execute(
            "UPDATE memory_rewinds SET result=? WHERE project=? AND action=? AND result IS NULL",
            params![result.to_string(), h.key, action]
        )? == 1,
        "memory_rewind_busy"
    );
    store
        .reconcile_index_locked(false)
        .context("memory_history_unavailable")?;
    Ok(result)
}

impl History {
    // Only pre-executor calls can enter this path. Store the manual decision
    // separately from SDK windows and never attribute the observed bytes.
    fn release_legacy_call(&self, store: &MemoryStore, id: &str, ack: bool) -> Result<Value> {
        let key = format!("legacy-call:{id}");
        let tx = self.db.unchecked_transaction()?;
        let file=tx.query_row("SELECT file FROM memory_calls WHERE project=?1 AND id=?2 AND done=0 AND NOT EXISTS (SELECT 1 FROM memory_executors WHERE project=?1 AND id=?2)",params![self.key,id],|r|r.get::<_,String>(0)).optional()?.context("memory_version_not_found")?;
        ensure!(ack, "memory_rewind_busy");
        let result = json!({"status":"pending","actionId":id,"writerVerified":false,"ownerConfirmedStopped":true,"externalWritesGuaranteed":false});
        tx.execute(
            "UPDATE memory_calls SET done=1,contested=1,verified=0 WHERE project=? AND id=?",
            params![self.key, id],
        )?;
        tx.execute(
            "INSERT INTO memory_actions(project,action,request,result) VALUES(?,?,'legacy-call',?)",
            params![self.key, key, result.to_string()],
        )?;
        tx.commit()?;
        if !self.pending(&file)? {
            self.sync_file(store, &file)
                .context("memory_history_unavailable")?;
        }
        store
            .reconcile_index_locked(false)
            .context("memory_history_unavailable")?;
        Ok(result)
    }
}

pub(super) fn executor_identity(pid: u32) -> Result<String> {
    #[cfg(target_os = "linux")]
    {
        linux_writer::read(pid).context("missing executor identity")
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(crate::platform::process::process_started_at(pid)?.to_rfc3339())
    }
}

pub(super) fn stopped(pid: u32, launched: &str) -> bool {
    writer_status(Some(pid), Some(launched)) == Some(true)
}

fn writer_status(pid: Option<u32>, launched: Option<&str>) -> Option<bool> {
    let pid = pid.filter(|p| *p > 0)?;
    // The same PID with a different OS creation time belongs to another
    // process. An inaccessible process is not evidence of exit.
    let launched = launched?;
    #[cfg(target_os = "linux")]
    if let Some(current) = linux_writer::read(pid) {
        return linux_writer::changed(launched, &current);
    }
    #[cfg(not(target_os = "linux"))]
    {
        let start = chrono::DateTime::parse_from_rfc3339(launched).ok()?;
        if let Ok(current) = crate::platform::process::process_started_at(pid) {
            return Some(current != start.with_timezone(&Utc));
        }
    }
    #[cfg(windows)]
    {
        (crate::platform::process::windows_process_is_running_without_tasklist(pid) == Some(false))
            .then_some(true)
    }
    #[cfg(not(windows))]
    {
        (pid <= i32::MAX as u32 && !crate::platform::process::process_is_running(pid))
            .then_some(true)
    }
}

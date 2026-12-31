//! Point CAS for scope-timeout reconciliation. Open and validate before
//! probing external resources. No SQLite transaction spans the probe.
use super::*;
use anyhow::ensure;

pub(crate) struct PreparedOffline {
    db: Connection,
    lock: std::fs::File,
    home: PathBuf,
    key: String,
    instance: String,
    rev: i64,
    json: String,
    pub(crate) current: CutexSessionRecord,
}

impl PreparedOffline {
    pub(crate) fn read(path: &Path, key: &str) -> anyhow::Result<Self> {
        let home = path.parent().context("session store has no parent")?.to_owned();
        let file = ensure_ready(path, false, false)?.context("offline session database missing")?;
        let lock = super::super::open_store_lock(&home.join(super::super::CUTEX_SESSIONS_LOCK_FILE))?;
        let db = open_existing(&file)?;
        db.busy_timeout(Duration::ZERO)?;
        let (instance, rev, json): (String, i64, String) = db.query_row(
            "SELECT h.instance,s.rev,s.record_json FROM session_query_head h, sessions s WHERE h.singleton=1 AND s.key=?1",
            [key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).context("offline target disappeared")?;
        let current = serde_json::from_str(&json)?;
        Ok(Self { db, lock, home, key: key.into(), instance, rev, json, current })
    }

    /// Same writer order and change-feed triggers as indexed::mutate_at.
    /// Compare the exact target, not unrelated activity. The cache refreshes
    /// on its next revision read. No cache mutex or pooled connection here.
    pub(crate) fn try_commit<G>(
        mut self,
        replacement: Option<CutexSessionRecord>,
        registration: impl FnOnce(&CutexSessionRecord) -> anyhow::Result<G>,
    ) -> anyhow::Result<()> {
        let _lock = FileGuard::try_acquire(self.lock, Lock::SessionStore)?
            .context("offline session writer busy")?;
        // A failed BEGIN owns no transaction. The timer covers the full
        // commit or rollback, including early returns from the receipt path.
        // This private connection uses zero busy timeout, unlike the pool.
        let tx = crate::store::sqlite_contention::context(
            crate::platform::lock_accounting::runtime::Immediate::begin(
                &mut self.db, "offline_immediate",
            ).map_err(Into::into),
            "sessions", "begin", "immediate", 0,
        )?;
        let same: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM session_query_head h, sessions s WHERE h.singleton=1
             AND h.instance=?1 AND s.key=?2 AND s.rev=?3 AND s.record_json=?4)",
            params![self.instance, self.key, self.rev, self.json],
            |row| row.get(0),
        )?;
        ensure!(same, "session changed during offline proof");
        let Some(updated) = replacement else {
            let _guard = registration(&self.current)?;
            return Ok(());
        };
        let next = read_revision(&tx)?.checked_add(1).context("session revision overflow")?;
        let _admission = crate::profiles::cleanup_admission::admit_new_bindings(
            [(Some(&self.current), &updated)],
        )?;
        let mut base = CutexSessionStore::default();
        base.sessions.insert(self.key.clone(), self.current);
        let mut touched = TouchedRows::default();
        touched.sessions.insert(self.key.clone());
        touched.preserve_json.insert(self.key.clone());
        touched.values.sessions.insert(self.key.clone(), updated);
        let mut changes = Changes::default();
        write_touched_sessions(&tx, Some(&self.home), &base, &touched, i64::try_from(next)?, &mut changes)?;
        ensure!(changes.sessions.len() == 1, "offline cleanup produced no change");
        tx.execute("UPDATE meta SET value=?1 WHERE key='store_revision'", [next.to_string()])?;
        // Take the nonblocking endpoint guard only after all preparation.
        // A late registration or a busy guard rolls back the transaction.
        let guard = registration(&base.sessions[&self.key])?;
        tx.commit()?;
        drop(guard);
        WRITTEN_ROW_BYTES.fetch_add(changes.bytes, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::store::{save_cutex_session_store_to_path, shared_session_row_at, try_with_session_store_lock};
    const ID: &str = "cutex.offline";

    fn fixture() -> (PathBuf, PathBuf, CutexSessionRecord) {
        let root = std::env::temp_dir().join(format!("offline-cas-{}", uuid::Uuid::new_v4()));
        let path = root.join("sessions.json");
        let mut record = CutexSessionRecord::new(
            ID.into(), Some("native".into()), "host".into(), "/work".into(), None,
        ).unwrap();
        record.runtime_generation = 7;
        record.runtime_pid = Some(17);
        let mut store = CutexSessionStore::default();
        store.sessions.insert(ID.into(), record.clone());
        save_cutex_session_store_to_path(&path, &store).unwrap();
        (root, path, record)
    }

    #[test]
    fn offline_commit_does_not_queue_for_either_writer_or_publish_after_bus_drift() {
        let (root, path, mut record) = fixture();
        let old = shared_session_row_at(&path, ID).unwrap().unwrap();
        record.runtime_pid = None;
        let file_busy = PreparedOffline::read(&path, ID).unwrap();
        try_with_session_store_lock(&path, || {
            assert!(file_busy.try_commit::<()>(Some(record.clone()), |_| panic!("busy file lock")).is_err());
            Ok(())
        }).unwrap().unwrap();
        let sqlite_busy = PreparedOffline::read(&path, ID).unwrap();
        let timeout: i64 = sqlite_busy.db.pragma_query_value(None, "busy_timeout", |r| r.get(0)).unwrap();
        assert_eq!(timeout, 0);
        let peer = Connection::open(database_path(&path)).unwrap();
        peer.execute_batch("BEGIN IMMEDIATE").unwrap();
        let error = sqlite_busy.try_commit::<()>(Some(record.clone()), |_| panic!("busy SQL writer")).unwrap_err();
        assert!(crate::store::sqlite_contention::is_busy_at(&error, "sessions", "begin"));
        let diagnostic = crate::store::sqlite_contention::describe(&error).unwrap();
        assert!(diagnostic.contains("transaction=immediate busy_timeout_ms=0 "), "{diagnostic}");
        peer.execute_batch("ROLLBACK").unwrap();
        let changed = PreparedOffline::read(&path, ID).unwrap();
        assert!(changed.try_commit::<()>(Some(record.clone()), |_| anyhow::bail!("new endpoint")).is_err());
        assert_eq!(shared_session_row_at(&path, ID).unwrap().unwrap(), old);
        let current = PreparedOffline::read(&path, ID).unwrap();
        current.try_commit(Some(record), |_| Ok(())).unwrap();
        assert_eq!(old.runtime_pid, Some(17));
        assert!(shared_session_row_at(&path, ID).unwrap().unwrap().runtime_pid.is_none());
        assert!(shared(&path).unwrap().sessions[ID].runtime_pid.is_none());
        drop(peer);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn offline_commit_rejects_a_new_store_instance_even_with_identical_row() {
        let (root, path, _) = fixture();
        let stale = PreparedOffline::read(&path, ID).unwrap();
        let peer = Connection::open(database_path(&path)).unwrap();
        peer.execute("UPDATE session_query_head SET instance=?1 WHERE singleton=1",
            [uuid::Uuid::new_v4().to_string()]).unwrap();
        let error = stale.try_commit::<()>(None, |_| panic!("published across instances")).unwrap_err();
        assert!(error.to_string().contains("changed during offline proof"));
        drop(peer);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn offline_commit_rejects_a_restarted_runtime_before_publication() {
        let (root, path, mut record) = fixture();
        let stale = PreparedOffline::read(&path, ID).unwrap();
        let mut cleared = record.clone();
        cleared.runtime_pid = None;
        // Even a reused PID must not authorize cleanup of a later generation.
        record.runtime_generation += 1;
        let mut store = crate::session::store::load_cutex_session_store_from_path(&path).unwrap();
        store.sessions.insert(ID.into(), record.clone());
        save_cutex_session_store_to_path(&path, &store).unwrap();
        let error = stale.try_commit::<()>(Some(cleared), |_| panic!("published after restart")).unwrap_err();
        assert!(error.to_string().contains("changed during offline proof"));
        let live = shared_session_row_at(&path, ID).unwrap().unwrap();
        assert_eq!(live.runtime_generation, record.runtime_generation);
        assert_eq!(live.runtime_pid, Some(17));
        std::fs::remove_dir_all(root).unwrap();
    }

    // Run capture in its own process so the global trace cannot include parallel tests.
    #[test]
    fn offline_transaction_capture() {
        if crate::config::env::var_os("CUTEX_TEST_OFFLINE_CAPTURE").is_none() {
            let home = std::env::temp_dir().join(format!("offline-trace-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&home).unwrap();
            std::fs::File::create_new(home.join(crate::config::paths::PRIVATE_HOME_MARKER)).unwrap();
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "session::store::sqlite::offline::tests::offline_transaction_capture", "--nocapture"])
                .env_remove("TETHYS_UNE_TEST_OFFLINE_CAPTURE")
                .env("CUTEX_TEST_OFFLINE_CAPTURE", "1")
                .env("HOME", &home)
                .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME").env("CUTEX_TEST_PRIVATE_HOME", &home)
                .env_remove("TETHYS_UNE_TEST_LOCK_TRACE_DIR").env("CUTEX_TEST_LOCK_TRACE_DIR", &home)
                .env_remove("TETHYS_UNE_TEST_LOCK_TRACE_PID").env_remove("CUTEX_TEST_LOCK_TRACE_PID")
                .spawn().unwrap();
            let status = child.wait().unwrap();
            assert!(home.join(format!("{}.jsonl", child.id())).is_file());
            std::fs::remove_dir_all(home).unwrap();
            assert!(status.success());
            return;
        }

        let (root, path, mut record) = fixture();
        record.runtime_pid = None;
        let busy = PreparedOffline::read(&path, ID).unwrap();
        let rejected = PreparedOffline::read(&path, ID).unwrap();
        let unchanged = PreparedOffline::read(&path, ID).unwrap();
        let write = PreparedOffline::read(&path, ID).unwrap();
        let peer = Connection::open(database_path(&path)).unwrap();
        peer.execute_batch("BEGIN IMMEDIATE").unwrap();
        crate::platform::lock_accounting::runtime::start().unwrap();
        assert!(busy.try_commit::<()>(None, |_| panic!("busy writer")).is_err());
        peer.execute_batch("ROLLBACK").unwrap();
        assert!(rejected.try_commit::<()>(Some(record.clone()), |_| anyhow::bail!("late binding")).is_err());
        unchanged.try_commit(None, |_| Ok(())).unwrap();
        write.try_commit(Some(record), |_| Ok(())).unwrap();
        drop(peer);

        let dir = PathBuf::from(crate::config::env::var_os("CUTEX_TEST_LOCK_TRACE_DIR").unwrap());
        let pid = std::process::id();
        std::fs::File::create_new(dir.join(format!("stop-{pid}"))).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        let text = loop {
            let data = std::fs::read_to_string(dir.join(format!("{pid}.jsonl"))).unwrap();
            if data.contains(r#""event":"end""#) && data.ends_with('\n') { break data; }
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        };
        print!("{text}");
        let rows: Vec<serde_json::Value> = text.lines().map(|s| serde_json::from_str(s).unwrap()).collect();
        let footer = rows.last().unwrap();
        assert_eq!(footer["acquired"], 7);
        assert_eq!(footer["released"], 7);
        assert_eq!(footer["dropped"], 0);
        let holds = |label: &str| rows.iter().filter(|r| r["lock"] == label).collect::<Vec<_>>();
        let outer = holds("session_store");
        let inner = holds("offline_immediate");
        assert_eq!(outer.len(), 4);
        assert_eq!(inner.len(), 3); // Failed BEGIN has no transaction lifetime.
        let ns = |r: &serde_json::Value, key: &str| r[key].as_u64().unwrap();
        for (file, tx) in outer[1..].iter().zip(inner) {
            assert_eq!(tx["mode"], "transaction");
            let start = ns(tx, "acquiredNs");
            assert!(ns(file, "acquiredNs") <= start - ns(tx, "waitNs"));
            assert!(start + ns(tx, "holdNs") <= ns(file, "acquiredNs") + ns(file, "holdNs"));
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}

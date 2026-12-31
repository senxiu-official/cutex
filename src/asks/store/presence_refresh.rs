//! Presence is a projection. Build it before taking delivery authority;
//! commit only the observed generation, or let the caller observe again.

use super::{
    admission_metrics, ask_state_changes, diagnostics, diff_singleton, encode_row, AskState,
    AskStore, PositionedSnapshot, Presence,
};
use crate::agent_management::{pending_forget, AgentManagementStore};
use crate::asks::{agent_pause, pause_admission, project_control};
use crate::management::v2::hot_store::{self, ask_changes, RowChange};
use crate::platform::file_stamp::proof;
use crate::platform::lock_accounting::{self, runtime, FileGuard, Lock};
use crate::session::store as sessions;
use anyhow::Context;
use std::collections::BTreeMap;

impl AskStore {
    /// Callers may back off between observations only outside all fences.
    pub fn can_refresh_presence() -> bool {
        !lock_accounting::thread_holds_file_lock() && !pause_admission::worker_fence_held()
    }

    /// The observer runs without any guards and returns the revision of the
    /// session snapshot it actually used. False means observe again, including
    /// when the caller is already inside an outer lifecycle operation.
    pub fn try_refresh_presence(
        &self,
        full: bool,
        observe: impl FnOnce(
            &AskState,
            &project_control::ProjectControlState,
            &crate::agent_management::AgentManagementSnapshot,
        ) -> anyhow::Result<(u64, BTreeMap<String, Presence>)>,
    ) -> anyhow::Result<bool> {
        if !Self::can_refresh_presence() {
            return Ok(false);
        }
        match self.refresh_presence_once(full, observe) {
            Err(error) if ask_changes::PauseReader::busy(&error) => {
                admission_metrics::Reason::SqliteBusy.count();
                Ok(false)
            }
            result => result,
        }
    }

    fn refresh_presence_once(
        &self,
        full: bool,
        observe: impl FnOnce(
            &AskState,
            &project_control::ProjectControlState,
            &crate::agent_management::AgentManagementSnapshot,
        ) -> anyhow::Result<(u64, BTreeMap<String, Presence>)>,
    ) -> anyhow::Result<bool> {
        let db_path = self.database_path();
        std::fs::create_dir_all(self.dir())?;
        let (position, before) = match self.try_positioned_snapshot()? {
            PositionedSnapshot::Ready(pos, state) => (Some(pos), state),
            PositionedSnapshot::RefreshBusy => return Ok(false),
            PositionedSnapshot::Uninitialized => {
                // No migration or schema setup inside the authority fence.
                self.prepare_gate_store()?;
                if self.state_path().try_exists()? {
                    return Ok(false);
                }
                drop(hot_store::prepare_ask_writer(&db_path, false)?);
                if !ask_changes::PauseReader::open(&db_path)?.confirmed_absent()? {
                    return Ok(false);
                }
                (None, Default::default())
            }
        };
        let roster = AgentManagementStore::open_default()?;
        let current_directory = roster.presence_directory_probe()?;
        let Some(snapshot) = roster.try_authority_directory()? else {
            return Ok(false);
        };
        let session_path = sessions::cutex_sessions_path()?;
        let session_revision = sessions::prepare_session_revision_read(&session_path)?;
        let mut projects = before.project_control.clone();
        let mut deleted = Default::default();
        let mut marker = None;
        if projects
            .projects
            .values()
            .any(|control| control.pause_id.is_some())
        {
            let Some((stamp, ids)) = pending_forget::admission_view()? else {
                return Ok(false);
            };
            deleted = ids;
            marker = Some((pending_forget::path()?, stamp));
            for (id, control) in &mut projects.projects {
                if control.pause_id.is_some() {
                    let membership = crate::management::v2::delegations::membership_with_deleted(
                        &snapshot, id, &deleted,
                    );
                    *control = project_control::project(control, &membership);
                }
            }
        }
        let (revision, observed) = observe(&before, &projects, &snapshot)?;
        let changed = projects != before.project_control
            || (full && observed.len() != before.presence.len())
            || observed.iter().any(|(id, entry)| {
                before.presence.get(id) != Some(entry)
                    || (full
                        && !entry.busy
                        && entry.agent_pause.as_ref().is_some_and(|pause| {
                            pause.phase == super::AgentPausePhase::Pausing
                                && pause.automatic_turn_gate
                                    != Some(crate::asks::automatic_gate::Status::Pending)
                        }))
            });
        let mut changes = Vec::new();
        if changed {
            super::note_whole_state_copy();
            let mut draft = (*before).clone();
            pause_admission::reconcile_with_deleted(&mut draft, &snapshot, &deleted);
            if full {
                draft.presence = observed.into();
            } else {
                draft.presence.extend(observed);
            }
            pause_admission::reconcile_with_deleted(&mut draft, &snapshot, &deleted);
            if full {
                let paused: Vec<_> = draft
                    .presence
                    .iter()
                    .filter(|(_, p)| p.agent_pause.is_some())
                    .map(|(id, p)| (id.clone(), p.busy))
                    .collect();
                for (id, busy) in paused {
                    agent_pause::settle(&mut draft, &id, busy, chrono::Utc::now());
                }
            }
            changes = ask_state_changes(&before, &draft)?;
            // No owner queue projection, grant, lease, or other cross-store effect.
            // Keep this check fail-closed if reconciliation ever grows new effects.
            for change in &changes {
                let (RowChange::Put {
                    collection, key, ..
                }
                | RowChange::Delete { collection, key }) = change;
                anyhow::ensure!(
                    collection == "presence"
                        || (collection == "state"
                            && matches!(key.as_str(), "notices" | "commands" | "project_control")),
                    "unexpected presence write to {collection}"
                );
            }
            if !changes.is_empty() {
                let next = before
                    .revision
                    .checked_add(1)
                    .context("presence revision overflow")?;
                diff_singleton(&mut changes, "revision", &before.revision, &next)?;
                if !hot_store::has_row(&db_path, "asks", "state", "routing")? {
                    changes.push(RowChange::Put {
                        collection: "state".into(),
                        key: "routing".into(),
                        value: encode_row(&before.routing)?,
                    });
                }
            }
        }

        let mut db = hot_store::open_selected_ask_writer(&db_path)?;
        let session_file = sessions::cleanup_lock_file(&session_path)?;
        let ask_file = self.lock_file()?;
        // Only a paused project depends on pending deletions. A missing
        // store cannot contain a paused project and needs a legacy proof instead.
        // Establish WAL sidecars before observing the directory of a cold
        // local store. This scalar read ends before the deferred transaction.
        let watched = if position.is_none() {
            db.query_row("PRAGMA schema_version", [], |_| Ok(()))?;
            Some((self.state_path(), None))
        } else {
            marker
        };
        let proof = if let Some((path, stamp)) = watched {
            let Some(proof) = proof::Proof::prepare(&path, stamp.as_ref())? else {
                admission_metrics::Reason::PositionChanged.count();
                return Ok(false);
            };
            Some(proof)
        } else {
            None
        };
        // BEGIN IMMEDIATE reserves the SQLite writer at zero busy timeout. Stage
        // the bounded collection set privately before any file guards. The SQL
        // position cannot move until commit/rollback. Never wait for a file
        // lock in this order: ordinary writers can hold it and need SQLite.
        let writing = !changes.is_empty();
        enum Pending<'a> {
            Write(runtime::Immediate<'a>),
            Read(runtime::Deferred<'a>),
        }
        let matches_position = |db: &rusqlite::Connection| -> anyhow::Result<bool> {
            if ask_changes::verified_position(db)? != position {
                return Ok(false);
            }
            if position.is_none() {
                return Ok(db.query_row(
                    "SELECT NOT EXISTS(SELECT 1 FROM hot_store_meta WHERE store='asks')
                     AND NOT EXISTS(SELECT 1 FROM hot_store_rows WHERE store='asks')",
                    [],
                    |row| row.get(0),
                )?);
            }
            Ok(true)
        };
        let pending = if writing {
            let tx = runtime::Immediate::begin(&mut db, "asks_immediate")?;
            if !matches_position(&tx)? {
                admission_metrics::Reason::PositionChanged.count();
                return Ok(false);
            }
            hot_store::apply_selected_ask_changes(
                &tx,
                position.as_ref().map_or(0, |pos| pos.generation),
                &changes,
            )?;
            Pending::Write(tx)
        } else {
            // BEGIN DEFERRED does not establish a read snapshot yet.
            Pending::Read(runtime::Deferred::begin(&mut db, "asks_deferred")?)
        };
        #[cfg(test)]
        tests::after_staging();

        // Declare guards after the transaction so a failed final proof releases
        // all file locks before SQLite rolls back the private rows.
        let wait = admission_metrics::Phase::AuthorityLockWait.start();
        let Some(authority) = roster.try_lock_delivery_mutations()? else {
            admission_metrics::Reason::AuthorityBusy.count();
            return Ok(false);
        };
        drop(wait);
        let hold = admission_metrics::Phase::AuthorityHold.start();
        let scope = admission_metrics::authority_scope();
        // Delivery authority alone fences the roster. In particular, avoid
        // probing an absent roster on disk under the session writer fence.
        if !current_directory()? {
            admission_metrics::Reason::PositionChanged.count();
            return Ok(false);
        }
        let Some(session) = FileGuard::try_acquire(session_file, Lock::SessionStore)? else {
            admission_metrics::Reason::ProbeBusy.count();
            return Ok(false);
        };
        if session_revision()? != revision {
            admission_metrics::Reason::PositionChanged.count();
            return Ok(false);
        }
        let Some(asks) = (if !writing {
            diagnostics::LockGuard::try_acquire(
                ask_file,
                diagnostics::Operation::Inspect,
                diagnostics::Mode::Shared,
            )?
        } else {
            diagnostics::LockGuard::try_acquire_exclusive(ask_file, diagnostics::Operation::Write)?
        }) else {
            admission_metrics::Reason::ProbeBusy.count();
            return Ok(false);
        };
        // No path lookup here. Recheck only the kernel notification queue,
        // including changes made while the SQL rows were staged.
        if proof.as_ref().is_some_and(|proof| !proof.current()) {
            admission_metrics::Reason::PositionChanged.count();
            return Ok(false);
        }
        match pending {
            // Writes retain all three guards through the durability boundary.
            Pending::Write(tx) => tx.commit()?,
            Pending::Read(tx) => {
                // All three proofs overlap at the shared Ask lock. Keep that lock
                // through the *first* read of the deferred transaction. A changed
                // epoch, sequence or generation still rejects the acknowledgement.
                drop(session);
                drop(scope);
                drop(hold);
                drop(authority);
                if !matches_position(&tx)? {
                    admission_metrics::Reason::PositionChanged.count();
                    return Ok(false);
                }
                drop(asks);
                tx.commit()?;
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fs2::FileExt;
    use std::time::{Duration, Instant};

    thread_local! {
        static AFTER_STAGE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    fn on_stage(hook: impl FnOnce() + 'static) {
        AFTER_STAGE.with(|slot| assert!(slot.replace(Some(Box::new(hook))).is_none()));
    }

    fn assert_staged() {
        assert!(AFTER_STAGE.with(|slot| slot.borrow().is_none()), "presence refresh did not reach staging");
    }

    pub(super) fn after_staging() {
        let hook = AFTER_STAGE.with(|slot| slot.take());
        if let Some(hook) = hook {
            assert!(
                AskStore::can_refresh_presence(),
                "staged rows under file locks"
            );
            hook();
        }
    }

    // The trace is process-global. Inject latency only in a private child,
    // after the rows are staged and before the first file guard is acquired.
    #[cfg(target_os = "linux")]
    #[test]
    fn presence_stage_over_50ms_reaches_runtime_gate() {
        use std::{env, fs, process::Command};
        const CHILD: &str = "CUTEX_TEST_C3_PRESENCE_CHILD";
        if crate::config::env::var_os(CHILD).is_some() {
            let dir = std::path::PathBuf::from(crate::config::env::var_os("CUTEX_TEST_LOCK_TRACE_DIR").unwrap());
            let (store, root) = super::super::tests::temp_store("presence-trace");
            store.with_state(|s| s.next_seq = 7).unwrap();
            runtime::start().unwrap();
            // One stale proof rolls back. A fresh observation commits.
            for stale in [true, false] {
                on_stage(|| std::thread::sleep(Duration::from_millis(51)));
                let applied = store
                    .try_refresh_presence(false, |_, _, _| {
                        let (revision, rows) = observed()?;
                        Ok((
                            if stale {
                                revision.wrapping_add(1)
                            } else {
                                revision
                            },
                            rows,
                        ))
                    })
                    .unwrap();
                assert_eq!(applied, !stale);
            }
            // An identical observation must be timed only as a deferred read.
            assert!(store
                .try_refresh_presence(false, |_, _, _| observed())
                .unwrap());
            let pid = std::process::id();
            fs::File::create_new(dir.join(format!("stop-{pid}"))).unwrap();
            let path = dir.join(format!("{pid}.jsonl"));
            let deadline = Instant::now() + Duration::from_secs(15);
            loop {
                let text = fs::read_to_string(&path).unwrap();
                if text.ends_with('\n') && text.contains("\"event\":\"end\"") {
                    break;
                }
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(5));
            }
            fs::remove_dir_all(root).unwrap();
            return;
        }
        let home = env::temp_dir().join(format!("presence-trace-{}", uuid::Uuid::new_v4()));
        let dir = home.join("trace");
        fs::create_dir_all(&dir).unwrap();
        fs::File::create_new(home.join(crate::config::paths::PRIVATE_HOME_MARKER)).unwrap();
        let mut child = Command::new(env::current_exe().unwrap())
            .args(["--exact", "asks::store::presence_refresh::tests::presence_stage_over_50ms_reaches_runtime_gate"])
            .env_remove(crate::config::env::current_name(CHILD).as_ref())
            .env(CHILD, "1")
            .env("HOME", &home)
            .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME").env("CUTEX_TEST_PRIVATE_HOME", &home)
            .env_remove("TETHYS_UNE_TEST_LOCK_TRACE_DIR").env("CUTEX_TEST_LOCK_TRACE_DIR", &dir)
            .env_remove("TETHYS_UNE_TEST_LOCK_TRACE_PID").env_remove("CUTEX_TEST_LOCK_TRACE_PID")
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let pid = child.id().to_string();
        assert!(child.wait().unwrap().success());
        let output = Command::new("python3")
            .args([
                "-I",
                "-B",
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/scripts/verify-lock-runtime.py"
                ),
                "--trace-dir",
            ])
            .arg(&dir)
            .args([
                "--expect",
                &pid,
                "--require",
                "asks_immediate",
                "--require",
                "asks_deferred",
            ])
            .output()
            .unwrap();
        fs::remove_dir_all(&home).unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["errors"], serde_json::json!([]), "{report}");
        assert_eq!(report["passed"], false);
        let writes = &report["groups"]["asks_immediate/transaction"];
        assert!(writes["over"].as_u64().unwrap() >= 2, "{report}");
        let slow = report["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| {
                event["lock"] == "asks_immediate"
                    && event["mode"] == "transaction"
                    && event["file"] == file!()
                    && event["holdNs"].as_u64().unwrap() > 50_000_000
            })
            .count();
        assert_eq!(slow, 2, "{report}");
    }

    #[test]
    fn staged_presence_is_private_and_late_session_change_rolls_it_back() {
        if super::super::tests::run_with_private_hot_cache() {
            return;
        }
        let (store, root) = super::super::tests::temp_store("presence-stage");
        let _instance = super::super::tests::private_authority(&root);
        store.with_state(|s| s.next_seq = 7).unwrap();
        let path = store.database_path();
        let before = ask_changes::current(&path).unwrap().unwrap();
        let original = before.clone();
        on_stage(move || {
            assert_eq!(ask_changes::current(&path).unwrap().unwrap(), original);
            let id = format!("cutex.{}", uuid::Uuid::new_v4());
            let record = crate::session::model::CutexSessionRecord::new(
                id.clone(),
                None,
                crate::platform::host::current_host_name(),
                path.parent().unwrap().display().to_string(),
                None,
            )
            .unwrap();
            sessions::with_locked_session_rows(&sessions::cutex_sessions_path().unwrap(), |rows| {
                rows.insert_session(&id, record);
                rows.commit()?;
                Ok(())
            })
            .unwrap();
        });
        assert!(!store
            .try_refresh_presence(false, |_, _, _| observed())
            .unwrap());
        assert!(AFTER_STAGE.with(|slot| slot.take().is_none()));
        assert_eq!(
            ask_changes::current(&store.database_path())
                .unwrap()
                .unwrap(),
            before
        );
        assert!(!store.shared().unwrap().presence.contains_key("target"));
        assert!(store
            .try_refresh_presence(false, |_, _, _| observed())
            .unwrap());
        assert!(store.shared().unwrap().presence["target"].online);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn unchanged_refresh_rechecks_ask_position_after_begin() {
        if super::super::tests::run_with_private_hot_cache() {
            return;
        }
        let (store, root) = super::super::tests::temp_store("presence-unchanged");
        let _instance = super::super::tests::private_authority(&root);
        store.with_state(|s| s.next_seq = 7).unwrap();
        assert!(store
            .try_refresh_presence(false, |_, _, _| observed())
            .unwrap());
        let path = store.database_path();
        let before = ask_changes::current(&path).unwrap().unwrap();
        let revision = store.shared().unwrap().revision;
        on_stage(move || {
            // A deferred BEGIN must not pin the WAL snapshot before the Ask fence.
            hot_store::commit_asks(
                &path,
                before.generation,
                vec![RowChange::Put {
                    collection: "state".into(),
                    key: "revision".into(),
                    value: serde_json::to_vec(&(revision + 1)).unwrap(),
                }],
            )
            .unwrap();
        });
        assert!(!store
            .try_refresh_presence(false, |_, _, _| observed())
            .unwrap());
        assert_staged();
        assert!(store
            .try_refresh_presence(false, |_, _, _| observed())
            .unwrap());
        assert_eq!(store.shared().unwrap().revision, revision + 1);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn legacy_file_created_during_first_write_prevents_bootstrap() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let (store, root) = super::super::tests::temp_store("presence-legacy");
        let legacy = store.state_path();
        on_stage(move || std::fs::write(legacy, b"{}").unwrap());
        assert!(!store
            .try_refresh_presence(true, |_, _, _| observed())
            .unwrap());
        assert!(store.state_path().try_exists().unwrap());
        let db = ask_changes::PauseReader::open(&store.database_path()).unwrap();
        assert!(db.confirmed_absent().unwrap());
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn bulk_presence_and_identical_replay_change_revision_once() {
        if super::super::tests::run_with_private_hot_cache() {
            return;
        }
        let (store, root) = super::super::tests::temp_store("presence-bulk");
        let _instance = super::super::tests::private_authority(&root);
        store.with_state(|s| s.next_seq = 7).unwrap();
        let before = store.shared().unwrap().revision;
        for _ in 0..2 {
            assert!(store
                .try_refresh_presence(true, |_, _, _| {
                    let (revision, rows) = observed()?;
                    Ok((
                        revision,
                        (0..512)
                            .map(|i| (format!("agent-{i}"), rows["target"].clone()))
                            .collect(),
                    ))
                })
                .unwrap());
            let after = store.shared().unwrap();
            assert_eq!(after.revision, before + 1);
            assert_eq!(after.presence.len(), 512);
        }
        // The process-wide recent ring may be incomplete in parallel suites.
        // Preserve measurements for isolated runs without relying on scheduling.
        let me = format!("{:?}", std::thread::current().id());
        for sample in lock_accounting::snapshot()["recent"].as_array().unwrap() {
            if sample["thread"] == me && sample["caller"]["file"] == file!() {
                eprintln!("presence-refresh-sample {sample}");
            }
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    fn observed() -> anyhow::Result<(u64, BTreeMap<String, Presence>)> {
        assert!(!admission_metrics::under_authority());
        assert!(!lock_accounting::thread_holds_file_lock());
        let revision = sessions::with_cutex_session_store(|s| s.store_revision.get())?;
        let entry = Presence {
            online: true,
            runtime_generation: Some(8),
            ..Default::default()
        };
        Ok((revision, [("target".to_owned(), entry)].into()))
    }

    #[test]
    fn busy_files_and_bus_defer_before_release_then_apply_once() {
        if super::super::tests::run_with_private_hot_cache() {
            return;
        }
        let (store, root) = super::super::tests::temp_store("busy-presence");
        let _instance = super::super::tests::private_authority(&root);
        store.with_state(|s| s.next_seq = 7).unwrap();
        let attempt = |full| {
            let start = Instant::now();
            assert!(!store
                .try_refresh_presence(full, |_, _, _| observed())
                .unwrap());
            assert!(start.elapsed() < Duration::from_secs(1));
            let roster = AgentManagementStore::open_default().unwrap();
            assert!(roster.try_lock_delivery_mutations().unwrap().is_some());
        };
        let path = sessions::cutex_sessions_path().unwrap();
        let _probe = sessions::prepare_session_revision_read(&path).unwrap();
        for file in [
            store.lock_file().unwrap(),
            sessions::cleanup_lock_file(&path).unwrap(),
        ] {
            file.lock_exclusive().unwrap();
            attempt(true);
            attempt(false);
        }
        let db = rusqlite::Connection::open(store.database_path()).unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        attempt(true);
        attempt(false);
        db.execute_batch("ROLLBACK").unwrap();
        let before = store.shared().unwrap();
        assert!(!before.presence.contains_key("target"));
        for full in [false, true] {
            assert!(store
                .try_refresh_presence(full, |_, _, _| observed())
                .unwrap());
            let after = store.shared().unwrap();
            assert_eq!(after.revision, before.revision + 1);
            assert!(after.presence["target"].online);
        }
        drop(db);
        drop(before);
        drop(_probe);
        drop(store);
        drop(_instance);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn changed_turn_or_session_revision_invalidates_old_observation() {
        if super::super::tests::run_with_private_hot_cache() {
            return;
        }
        let (store, root) = super::super::tests::temp_store("stale-presence");
        let _instance = super::super::tests::private_authority(&root);
        store.with_state(|s| s.next_seq = 7).unwrap();
        for full in [true, false] {
            let expected = store.shared().unwrap().next_seq + 1;
            assert!(!store
                .try_refresh_presence(full, |_, _, _| {
                    let observed = observed()?;
                    store.with_state(|state| {
                        let p = state.presence.entry("target".into()).or_default();
                        p.busy = true;
                        p.turn_id = Some("new".into());
                        p.runtime_generation = Some(9);
                        state.next_seq += 1;
                    })?;
                    Ok(observed)
                })
                .unwrap());
            assert!(!store
                .try_refresh_presence(full, |_, _, _| {
                    let (revision, entries) = observed()?;
                    Ok((revision.wrapping_add(1), entries))
                })
                .unwrap());
            let after = store.shared().unwrap();
            assert_eq!(after.next_seq, expected, "the replacement turn must reach the store");
            assert_eq!(after.presence["target"].turn_id.as_deref(), Some("new"));
            assert_eq!(after.presence["target"].runtime_generation, Some(9));
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn launch_claim_committed_during_refresh_protects_pending_wake() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let (store, root) = super::super::tests::temp_store("presence-wake-claim");
        let id = format!("cutex.{}", uuid::Uuid::new_v4());
        let path = sessions::cutex_sessions_path().unwrap();
        let record = crate::session::model::CutexSessionRecord::new(
            id.clone(),
            None,
            crate::platform::host::current_host_name(),
            root.display().to_string(),
            None,
        )
        .unwrap();
        sessions::with_locked_session_rows(&path, |rows| {
            rows.insert_session(&id, record);
            rows.commit()?;
            Ok(())
        })
        .unwrap();
        let mut reserved = Presence::default();
        reserved.wake_pending = Some("dispatch".into());
        store
            .with_state(|s| s.presence.insert(id.clone(), reserved.clone()))
            .unwrap();
        let applied = store
            .try_refresh_presence(true, |_, _, _| {
                let revision = sessions::with_cutex_session_store(|s| {
                    assert!(s.sessions[&id].app_server_launch_claim_id.is_none());
                    s.store_revision.get()
                })?;
                let mut released = reserved.clone();
                released.wake_pending = None;
                sessions::with_locked_session_rows(&path, |rows| {
                    rows.session_mut(&id).unwrap().app_server_launch_claim_id =
                        Some("new-claim".into());
                    rows.commit()?;
                    Ok(())
                })?;
                Ok((revision, [(id.clone(), released)].into()))
            })
            .unwrap();
        assert!(!applied);
        assert_eq!(store.snapshot().unwrap().presence[&id], reserved);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn prepared_presence_does_not_publish_after_directory_or_deletion_changes() {
        if super::super::tests::run_with_private_hot_cache() {
            return;
        }
        let (store, root) = super::super::tests::temp_store("changed-presence-proof");
        let _instance = super::super::tests::private_authority(&root);
        let roster = AgentManagementStore::open_default().unwrap();
        roster.with_state(true, |s| Ok((s, (), true))).unwrap();
        store
            .with_state(|s| {
                s.project_control.projects.insert(
                    "alpha".to_owned(),
                    project_control::RunControl {
                        project_id: "alpha".into(),
                        epoch: 1,
                        pause_id: Some("p1".into()),
                        requested_by: None,
                        requested_at: None,
                        mode: Default::default(),
                        scope: Default::default(),
                        note: None,
                        membership_revision: 1,
                        excluded_session_ids: Default::default(),
                        members: Default::default(),
                        interrupt_unknown: Default::default(),
                        notice_claimed: Default::default(),
                    },
                );
            })
            .unwrap();
        let initial = store.shared().unwrap().revision;
        assert!(!pending_forget::path().unwrap().try_exists().unwrap());
        on_stage(|| pending_forget::mark("late").unwrap());
        assert!(!store
            .try_refresh_presence(false, |_, _, _| observed())
            .unwrap());
        assert_staged();
        pending_forget::clear("late").unwrap();
        assert_eq!(store.shared().unwrap().revision, initial);
        for full in [true, false] {
            let roster_before = roster.directory_snapshot_shared().unwrap().store_revision;
            assert!(!store
                .try_refresh_presence(full, |_, _, _| {
                    let data = observed()?;
                    let _authority = roster.lock_mutations()?;
                    roster.with_state(true, |s| Ok((s, (), true)))?;
                    Ok(data)
                })
                .unwrap());
            assert!(roster.directory_snapshot_shared().unwrap().store_revision > roster_before);
            // A clear on an absent marker is not a change. Seed each case
            // independently so the callback always changes what was proved.
            if full {
                pending_forget::clear("target").unwrap();
            } else {
                pending_forget::mark("target").unwrap();
            }
            assert!(!store
                .try_refresh_presence(full, |_, _, _| {
                    let data = observed()?;
                    if full {
                        pending_forget::mark("target")?;
                    } else {
                        pending_forget::clear("target")?;
                    }
                    Ok(data)
                })
                .unwrap());
            assert_eq!(pending_forget::pending().contains("target"), full);
            // The marker is independent of both authority locks. Its last
            // validation must also catch a change during the staged write.
            on_stage(|| pending_forget::mark("other").unwrap());
            assert!(!store
                .try_refresh_presence(full, |_, _, _| observed())
                .unwrap());
            assert_staged();
            pending_forget::clear("other").unwrap();
            assert_eq!(store.shared().unwrap().revision, initial);
        }
        assert!(store
            .try_refresh_presence(true, |_, _, _| observed())
            .unwrap());
        assert!(store.shared().unwrap().presence["target"].online);
        roster.close_test_reader();
        drop(roster);
        drop(store);
        drop(_instance);
        std::fs::remove_dir_all(root).unwrap();
    }
}

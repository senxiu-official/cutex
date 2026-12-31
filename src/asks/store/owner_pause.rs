//! Cold owner pause preparation owns no queue lease. The callback still
//! runs once, after revalidating the AskStore under the exclusive lock.
use super::{AskState, AskStore};
use crate::platform::file_stamp::proof::Proof;
use crate::management::v2::user_input::UserInputRepository;
use std::io::ErrorKind;

pub(super) struct Prepared {
    queue: UserInputRepository,
    proof: Proof,
}

impl Prepared {
    pub(super) fn open(store: &AskStore) -> anyhow::Result<Self> {
        let path = UserInputRepository::ask_queue_path(&store.queue_root);
        // Do not let opening the queue chmod or migrate through a link.
        for (entry, directory) in [(&store.queue_root, true), (&path, false)] {
            match std::fs::symlink_metadata(entry) {
                Ok(meta) => anyhow::ensure!(
                    if directory {
                        meta.is_dir()
                    } else {
                        meta.is_file()
                    },
                    "invalid owner queue path"
                ),
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        let queue = store.queue_repository()?;
        let proof = Proof::database(&path)?;
        queue.verify_ask_queue(&path)?;
        let prepared = Self { queue, proof };
        prepared.check()?;
        Ok(prepared)
    }

    pub(super) fn check(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.proof.current(),
            "owner queue path changed during pause"
        );
        Ok(())
    }

    pub(super) fn sync(&self, before: &AskState, state: &AskState) -> anyhow::Result<()> {
        self.check()?;
        UserInputRepository::sync_asks_mode(
            Some(&self.queue),
            before,
            state,
            false,
            None,
            Some(&|| self.check()),
        )?
        .expect("blocking owner pause writer");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::{reader_safety_tests::on_writer_lock, tests::temp_store};
    use crate::asks::control::{owner_pause, owner_pause_in_store};
    use chrono::Utc;
    use std::fs;

    #[test]
    fn first_owner_pause_prepares_before_lock_and_syncs_once() {
        let (store, dir) = temp_store("owner-pause-prepare");
        let root = dir.clone();
        on_writer_lock(move || {
            assert!(!crate::platform::lock_accounting::thread_holds_file_lock());
            let db = rusqlite::Connection::open_with_flags(
                root.join("owner-input/owner-input.sqlite3"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            assert_eq!(
                db.query_row("SELECT count(*) FROM owner_sessions", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
        });
        let now = Utc::now();
        assert_eq!(
            owner_pause_in_store(&store, "one", now).unwrap()["changed"],
            true
        );
        assert_eq!(
            owner_pause_in_store(&store, "one", now).unwrap()["changed"],
            false
        );
        assert_eq!(store.shared().unwrap().revision, 1);
        let db = rusqlite::Connection::open_with_flags(
            dir.join("owner-input/owner-input.sqlite3"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        assert_eq!(
            db.query_row(
                "SELECT asks_revision FROM owner_sessions WHERE session='one'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );
        drop(db);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cold_unrelated_write_does_not_prepare_an_owner_queue() {
        let (store, dir) = temp_store("owner-pause-empty");
        store.with_state(|s| s.next_seq = 7).unwrap();
        assert!(!dir.join("owner-input").exists());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn another_first_writer_wins_before_the_only_callback() {
        let (store, dir) = temp_store("owner-pause-revalidate");
        let competing = store.clone();
        on_writer_lock(move || {
            owner_pause_in_store(&competing, "other", Utc::now()).unwrap();
        });
        let mut calls = 0;
        store
            .with_owner_pause(|state| {
                calls += 1;
                assert!(state.pauses.contains_key("other"));
                owner_pause(state, "one", Utc::now())
            })
            .unwrap();
        assert_eq!(calls, 1);
        let state = store.shared().unwrap();
        assert_eq!(state.revision, 2);
        assert_eq!(state.pauses.len(), 2);
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn owner_pause_refuses_a_link_before_queue_initialization() {
        let (store, dir) = temp_store("owner-pause-link");
        let target = dir.join("outside");
        fs::create_dir_all(&target).unwrap();
        std::os::unix::fs::symlink(&target, dir.join("owner-input")).unwrap();
        assert!(owner_pause_in_store(&store, "one", Utc::now()).is_err());
        assert!(target.read_dir().unwrap().next().is_none());
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn stale_pooled_writer_cannot_replace_a_new_queue() {
        let (store, dir) = temp_store("owner-pause-stale");
        let stale = store.queue_repository().unwrap();
        let (other, second) = temp_store("owner-pause-other");
        drop(other.queue_repository().unwrap());
        fs::rename(dir.join("owner-input"), dir.join("detached")).unwrap();
        fs::rename(second.join("owner-input"), dir.join("owner-input")).unwrap();
        assert!(owner_pause_in_store(&store, "one", Utc::now()).is_err());
        drop(stale);
        assert!(store.shared().unwrap().pauses.is_empty());
        fs::remove_dir_all(dir).unwrap();
        fs::remove_dir_all(second).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn replaced_queue_rejects_pause_before_callback() {
        let (store, dir) = temp_store("owner-pause-replaced");
        let root = dir.clone();
        on_writer_lock(move || {
            fs::rename(root.join("owner-input"), root.join("detached")).unwrap();
            fs::create_dir(root.join("owner-input")).unwrap();
        });
        let mut ran = false;
        let result = store.with_owner_pause(|state| {
            ran = true;
            owner_pause(state, "one", Utc::now())
        });
        assert!(result.is_err());
        assert!(!ran);
        assert!(!dir.join("owner-input/owner-input.sqlite3").exists());
        assert!(store.shared().unwrap().pauses.is_empty());
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn changed_queue_after_dispatch_does_not_replay_or_publish() {
        let (store, dir) = temp_store("owner-pause-replay");
        let mut calls = 0;
        let result = store.with_owner_pause(|state| {
            calls += 1;
            owner_pause(state, "one", Utc::now());
            let path = dir.join("owner-input/owner-input.sqlite3");
            fs::rename(&path, path.with_extension("detached")).unwrap();
            fs::write(&path, b"replacement").unwrap();
        });
        assert!(result.is_err());
        assert_eq!(calls, 1);
        assert!(store.shared().unwrap().pauses.is_empty());
        assert_eq!(
            fs::read(dir.join("owner-input/owner-input.sqlite3")).unwrap(),
            b"replacement"
        );
        fs::remove_dir_all(dir).unwrap();
    }
}

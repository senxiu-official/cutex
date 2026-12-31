//! A journal path has independent stop and ordinary workers. An entry is
//! reserved before starting a thread. After a successful spawn only that
//! thread can retire the entry, even if it finishes before spawn returns.
use std::{
    collections::{hash_map::Entry, HashMap},
    io,
    path::PathBuf,
    sync::{mpsc::SyncSender, Mutex},
};

pub type Lane = (PathBuf, bool);

struct Worker<T> {
    notified: bool,
    waiters: HashMap<String, SyncSender<T>>,
}

pub struct Registry<T>(Mutex<HashMap<Lane, Worker<T>>>);

impl<T> Registry<T> {
    pub fn new() -> Self {
        Self(Mutex::new(HashMap::new()))
    }

    fn reserve(&self, lane: &Lane, waiter: Option<(String, SyncSender<T>)>) -> bool {
        let mut workers = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let (worker, start) = match workers.entry(lane.clone()) {
            Entry::Vacant(slot) => (
                slot.insert(Worker {
                    notified: false,
                    waiters: HashMap::new(),
                }),
                true,
            ),
            Entry::Occupied(slot) => (slot.into_mut(), false),
        };
        // A wake during launch also requests a handoff if that launch fails.
        if !start {
            worker.notified = true;
        }
        if let Some((action, sender)) = waiter {
            if worker.waiters.len() < 128 {
                worker.waiters.entry(action).or_insert(sender);
            }
        }
        start
    }

    pub fn wake(
        &self,
        lane: Lane,
        waiter: Option<(String, SyncSender<T>)>,
        mut launch: impl FnMut(Lane) -> io::Result<()>,
    ) -> io::Result<()> {
        if !self.reserve(&lane, waiter) {
            return Ok(());
        }
        // No registry guard survives reserve. A launch error means no child
        // exists, so this caller still owns the reservation. Coalesce racing
        // wakes into one bounded replacement attempt, preserving all waiters.
        if let Err(error) = launch(lane.clone()) {
            if self.retire_if_idle(&lane) {
                return Err(error);
            }
            if let Err(error) = launch(lane.clone()) {
                // A persistent spawn failure leaves durable work untouched.
                // Drop the fast reply channels and let the next wake take over.
                let retired = self
                    .0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&lane);
                drop(retired);
                return Err(error);
            }
        }
        Ok(())
    }

    pub fn begin_scan(&self, lane: &Lane) {
        let mut workers = self.0.lock().unwrap_or_else(|e| e.into_inner());
        workers.get_mut(lane).expect("worker reservation").notified = false;
    }

    /// A wake between the empty scan and this removal keeps the worker live.
    pub fn retire_if_idle(&self, lane: &Lane) -> bool {
        let mut workers = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let worker = workers.get_mut(lane).expect("worker reservation");
        if std::mem::take(&mut worker.notified) {
            return false;
        }
        let retired = workers.remove(lane);
        drop(workers);
        drop(retired);
        true
    }

    pub fn take_waiter(&self, lane: &Lane, action: &str) -> Option<SyncSender<T>> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(lane)?
            .waiters
            .remove(action)
    }

    #[cfg(test)]
    pub fn active(&self, file: &std::path::Path) -> bool {
        self.0.lock().unwrap().keys().any(|(p, _)| p == file)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{mpsc, Arc, Barrier},
        thread,
        time::Duration,
    };

    #[test]
    fn racing_wakes_share_one_launch_and_stop_starts_independently() {
        let registry = Arc::new(Registry::<usize>::new());
        let lane = (PathBuf::from("fixture"), false);
        let (entered, started) = mpsc::sync_channel(1);
        let (release, paused) = mpsc::channel();
        let first = registry.clone();
        let key = lane.clone();
        let leader = thread::spawn(move || {
            first.wake(key, None, |_| {
                assert!(
                    first.0.try_lock().is_ok(),
                    "launch still holds registry mutex"
                );
                entered.send(()).unwrap();
                paused.recv_timeout(Duration::from_secs(10)).unwrap();
                Ok(())
            })
        });
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        const N: usize = 24;
        let gate = Arc::new(Barrier::new(N + 1));
        let followers: Vec<_> = (0..N)
            .map(|i| {
                let gate = gate.clone();
                let key = lane.clone();
                let registry = registry.clone();
                thread::spawn(move || {
                    let (sender, reply) = mpsc::sync_channel(1);
                    gate.wait();
                    registry
                        .wake(key, Some((i.to_string(), sender)), |_| {
                            panic!("second same-lane launch")
                        })
                        .unwrap();
                    reply
                })
            })
            .collect();
        gate.wait();
        let stop = (lane.0.clone(), true);
        let (sent, received) = mpsc::channel();
        registry
            .wake(stop.clone(), None, |key| {
                let other = registry.clone();
                let result = sent.clone();
                thread::Builder::new()
                    .spawn(move || {
                        other.begin_scan(&key);
                        result.send(other.retire_if_idle(&key)).unwrap();
                    })
                    .map(drop)
            })
            .unwrap();
        assert!(received.recv_timeout(Duration::from_secs(5)).unwrap());
        let replies: Vec<_> = followers.into_iter().map(|t| t.join().unwrap()).collect();
        release.send(()).unwrap();
        leader.join().unwrap().unwrap();
        registry.begin_scan(&lane);
        for (i, reply) in replies.into_iter().enumerate() {
            registry
                .take_waiter(&lane, &i.to_string())
                .unwrap()
                .try_send(i)
                .unwrap();
            assert_eq!(reply.try_recv().unwrap(), i);
        }
        assert!(registry.retire_if_idle(&lane));
        assert!(!registry.active(&lane.0));
    }

    #[test]
    fn failed_start_preserves_joiners_and_recovers_without_duplicate_worker() {
        let registry = Registry::<u8>::new();
        let lane = (PathBuf::from("fixture"), false);
        let (first, first_rx) = mpsc::sync_channel(1);
        let (other, other_rx) = mpsc::sync_channel(1);
        let mut launches = 0;
        registry
            .wake(lane.clone(), Some(("original".into(), first)), |key| {
                launches += 1;
                assert!(registry.0.try_lock().is_ok());
                if launches == 1 {
                    thread::scope(|scope| {
                        scope.spawn(|| {
                            registry
                                .wake(key, Some(("joined".into(), other.clone())), |_| {
                                    panic!("overlapping registration spawned twice")
                                })
                                .unwrap()
                        });
                    });
                    return Err(io::Error::other("first launch failed"));
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(launches, 2);
        for (id, rx) in [("original", first_rx), ("joined", other_rx)] {
            registry
                .take_waiter(&lane, id)
                .unwrap()
                .try_send(7)
                .unwrap();
            assert_eq!(rx.try_recv().unwrap(), 7);
        }
        registry.begin_scan(&lane);
        registry
            .wake(lane.clone(), None, |_| panic!("empty scan race"))
            .unwrap();
        assert!(!registry.retire_if_idle(&lane));
        registry.begin_scan(&lane);
        assert!(registry.retire_if_idle(&lane));
    }

    #[test]
    fn terminal_launch_error_releases_slot_channels_and_allows_later_wake() {
        let registry = Registry::<u8>::new();
        let lane = (PathBuf::from("fixture"), true);
        for overlaps in [false, true] {
            let (tx, rx) = mpsc::sync_channel(1);
            let mut attempts = 0;
            let result = registry.wake(lane.clone(), Some(("action".into(), tx)), |key| {
                attempts += 1;
                if overlaps {
                    registry
                        .wake(key, None, |_| panic!("duplicate launch"))
                        .unwrap();
                }
                Err(io::Error::other("no resources"))
            });
            assert!(result.is_err());
            assert_eq!(attempts, if overlaps { 2 } else { 1 });
            assert!(matches!(
                rx.try_recv(),
                Err(mpsc::TryRecvError::Disconnected)
            ));
            assert!(!registry.active(&lane.0));
        }
        // The worker may finish and a successor start before spawn returns.
        registry
            .wake(lane.clone(), None, |key| {
                registry.begin_scan(&key);
                assert!(registry.retire_if_idle(&key));
                registry.wake(key, None, |_| Ok(()))
            })
            .unwrap();
        assert!(registry.active(&lane.0));
        assert!(registry.retire_if_idle(&lane));
    }
}

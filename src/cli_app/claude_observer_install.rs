//! Serialize changes to one session's observer, including reconnects in the
//! same generation. This is independent of the input/lifecycle lane, which
//! explicit online and offline callers can already own. Only queue bookkeeping
//! holds the map mutex. Neither waiting nor adapter work holds a mutex.
use cutex::platform::lock_accounting::checked_operation;
use std::collections::{hash_map::Entry, HashMap, VecDeque};
use std::sync::{mpsc, Mutex, OnceLock};

type Queues = HashMap<String, VecDeque<mpsc::Sender<()>>>;

fn queues() -> &'static Mutex<Queues> {
    static QUEUES: OnceLock<Mutex<Queues>> = OnceLock::new();
    QUEUES.get_or_init(Default::default)
}

#[must_use]
pub(super) struct Reservation<'a>(&'a str);

pub(super) fn reserve(id: &str) -> anyhow::Result<Reservation<'_>> {
    let wait = {
        let mut queues = queues().lock().map_err(|_| anyhow::anyhow!("Claude observer queue poisoned"))?;
        match queues.entry(id.to_owned()) {
            Entry::Vacant(entry) => {
                entry.insert(VecDeque::new());
                None
            }
            Entry::Occupied(mut entry) => {
                let (tx, rx) = mpsc::channel();
                entry.get_mut().push_back(tx);
                Some(rx)
            }
        }
    };
    if let Some(rx) = wait {
        checked_operation!(ThreadWait, rx.recv())?;
    }
    Ok(Reservation(id))
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        loop {
            let next = {
                let mut queues = queues().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(next) = queues.get_mut(self.0).and_then(VecDeque::pop_front) else {
                    queues.remove(self.0);
                    return;
                };
                next
            };
            if next.send(()).is_ok() {
                return;
            }
        }
    }
}

#[cfg(test)]
pub(super) fn waiting(id: &str) -> Option<usize> {
    queues().lock().unwrap().get(id).map(VecDeque::len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{thread, time::{Duration, Instant}};

    #[test]
    fn slow_install_does_not_serialize_other_sessions_or_lose_same_session_waiters() {
        let first = reserve("install-a").unwrap();
        let (tx, rx) = mpsc::channel();
        let mut workers = Vec::new();
        for n in 1..=3 {
            let tx = tx.clone();
            workers.push(thread::spawn(move || {
                let _guard = reserve("install-a").unwrap();
                tx.send(n).unwrap();
            }));
            let deadline = Instant::now() + Duration::from_secs(3);
            while waiting("install-a") != Some(n) {
                assert!(Instant::now() < deadline);
                thread::yield_now();
            }
        }
        workers.push(thread::spawn(move || {
            let _guard = reserve("install-b").unwrap();
            tx.send(0).unwrap();
        }));
        assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), 0);
        assert!(rx.try_recv().is_err());
        drop(first);
        for n in 1..=3 {
            assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), n);
        }
        for worker in workers {
            worker.join().unwrap();
        }
        assert_eq!(waiting("install-a"), None);
        assert_eq!(waiting("install-b"), None);
    }
}

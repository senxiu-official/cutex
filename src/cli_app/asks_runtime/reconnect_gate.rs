use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Instant;

use super::RECONNECT_RETRY;

#[derive(Default)]
pub(super) struct Attempts(HashMap<String, (Instant, Weak<()>)>);

impl Attempts {
    /// Only the worker owns a strong reference. A failed spawn, early return
    /// or panic drops it without taking the scheduler mutex again.
    pub(super) fn claim(&mut self, session: &str, now: Instant) -> Option<Arc<()>> {
        if let Some((started, worker)) = self.0.get(session) {
            if now.duration_since(*started) < RECONNECT_RETRY || worker.upgrade().is_some() {
                return None;
            }
        }
        let worker = Arc::new(());
        self.0.insert(session.to_owned(), (now, Arc::downgrade(&worker)));
        Some(worker)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stalled_reconnect_remains_exclusive_after_retry_interval() {
        let mut attempts = Attempts::default();
        let start = Instant::now();
        let retry = start + RECONNECT_RETRY;
        let active = attempts.claim("a", start).unwrap();
        let (resume, held) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let _ = held.recv();
            drop(active);
        });
        let duplicate = attempts.claim("a", retry);
        let other = attempts.claim("b", retry);
        resume.send(()).unwrap();
        worker.join().unwrap();
        assert!(duplicate.is_none(), "a second reconnect overtook the stalled worker");
        assert!(other.is_some(), "an unrelated session should progress");
        let next = attempts.claim("a", retry).unwrap();
        drop(next);
        assert!(attempts.claim("a", retry).is_none(), "a fast failure still backs off");
        assert!(attempts.claim("a", retry + RECONNECT_RETRY).is_some());
    }
}

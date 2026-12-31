//! The owner input database leases its single connection to the next
//! transaction. No task or SQL closure is transferred: a timeout leaves
//! nothing behind that could execute after the caller has returned.
use super::{lock, Connection, Duration, Mutex, MutexGuard};
use crossbeam_channel::{bounded, Receiver, Sender};
use std::ops::{Deref, DerefMut};

pub(super) enum Writer {
    Ordinary(Mutex<Connection>),
    Owner(Sender<Connection>, Receiver<Connection>),
}

pub(super) enum Lease<'a> {
    Ordinary(MutexGuard<'a, Connection>),
    Owner(&'a Sender<Connection>, Option<Connection>),
}

impl Writer {
    pub(super) fn new(connection: Connection, owner: bool) -> Self {
        if !owner {
            return Self::Ordinary(Mutex::new(connection));
        }
        let (tx, rx) = bounded(1);
        tx.try_send(connection).expect("new writer slot is empty");
        Self::Owner(tx, rx)
    }

    pub(super) fn take(&self) -> Lease<'_> {
        match self {
            Self::Ordinary(m) => Lease::Ordinary(lock(m)),
            Self::Owner(tx, rx) => Lease::Owner(tx, Some(rx.recv().expect("live writer"))),
        }
    }

    pub(super) fn acquire(&self, budget: Duration) -> Option<Lease<'_>> {
        match self {
            Self::Ordinary(m) => match m.try_lock() {
                Ok(g) => Some(Lease::Ordinary(g)),
                Err(std::sync::TryLockError::Poisoned(e)) => Some(Lease::Ordinary(e.into_inner())),
                Err(std::sync::TryLockError::WouldBlock) => None,
            },
            Self::Owner(tx, rx) => {
                let connection = if budget.is_zero() {
                    rx.try_recv().ok()?
                } else {
                    let deadline = std::time::Instant::now() + budget;
                    let lease = Lease::Owner(tx, Some(rx.recv_deadline(deadline).ok()?));
                    // A descheduled recipient can wake after its deadline.
                    // Return the slot without starting a stale transaction.
                    return (std::time::Instant::now() < deadline).then_some(lease);
                };
                Some(Lease::Owner(tx, Some(connection)))
            }
        }
    }
}

impl Deref for Lease<'_> {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        match self {
            Self::Ordinary(g) => g,
            Self::Owner(_, c) => c.as_ref().expect("leased"),
        }
    }
}
impl DerefMut for Lease<'_> {
    fn deref_mut(&mut self) -> &mut Connection {
        match self {
            Self::Ordinary(g) => g,
            Self::Owner(_, c) => c.as_mut().expect("leased"),
        }
    }
}
impl Drop for Lease<'_> {
    fn drop(&mut self) {
        if let Self::Owner(tx, c) = self {
            tx.try_send(c.take().expect("leased"))
                .expect("only one writer lease");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timed_out_owner_never_runs_later_and_unwind_returns_connection() {
        let writer = Writer::new(Connection::open_in_memory().unwrap(), true);
        let lease = writer.take();
        assert!(writer.acquire(Duration::ZERO).is_none());
        assert!(writer.acquire(Duration::from_millis(1)).is_none());
        drop(lease);
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut lease = writer.acquire(Duration::ZERO).unwrap();
            let tx = lease.transaction().unwrap();
            tx.execute_batch("CREATE TABLE uncommitted(x)").unwrap();
            panic!("abort transaction");
        }));
        assert!(panic.is_err());
        let conn = writer.acquire(Duration::ZERO).unwrap();
        assert!(conn.is_autocommit());
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM sqlite_master WHERE name='uncommitted'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
    }

    #[test]
    fn one_owner_connection_moves_between_threads_without_reopening() {
        let writer = Writer::new(Connection::open_in_memory().unwrap(), true);
        let lease = writer.take();
        lease
            .execute_batch("CREATE TEMP TABLE marker(x); INSERT INTO marker VALUES(42)")
            .unwrap();
        std::thread::scope(|scope| {
            let receiver = scope.spawn(|| {
                let db = writer.acquire(Duration::from_secs(2)).unwrap();
                assert!(writer.acquire(Duration::ZERO).is_none());
                db.query_row("SELECT x FROM marker", [], |row| row.get::<_, i64>(0))
                    .unwrap()
            });
            drop(lease);
            assert_eq!(receiver.join().unwrap(), 42);
        });
        assert!(writer.acquire(Duration::ZERO).is_some());
    }
}

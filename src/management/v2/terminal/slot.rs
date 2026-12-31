//! Transfer the actual PTY handle in FIFO order. A stalled syscall owns only
//! its handle. Closing disconnects queued callers without waiting for it.
use crate::platform::lock_accounting::checked_operation;
use crate::platform::lock_accounting::runtime::{Timed, Wait};
use std::sync::MutexGuard;
use std::sync::{mpsc, Mutex};

const MAX_WAITERS: usize = 8;

pub(super) struct Slot<T> {
    state: Mutex<State<T>>,
    label: &'static str,
}

struct State<T> {
    handle: Option<T>,
    waiters: Vec<mpsc::Sender<T>>,
    closed: bool,
}

#[derive(Debug, PartialEq)]
pub(super) enum Unavailable {
    Closed,
    Busy,
}

impl<T> Slot<T> {
    pub(super) fn new(handle: T, label: &'static str) -> Self {
        Self {
            label,
            state: Mutex::new(State {
                handle: Some(handle),
                waiters: Vec::new(),
                closed: false,
            }),
        }
    }

    #[track_caller]
    fn slot_state(&self) -> Timed<MutexGuard<'_, State<T>>> {
        let wait = Wait::start();
        let guard = self.state.lock().expect("terminal slot");
        wait.guard(guard, self.label)
    }

    pub(super) fn closed(&self) -> bool {
        self.slot_state().closed
    }

    pub(super) fn close(&self) {
        let waiters = {
            let mut state = self.slot_state();
            state.closed = true;
            std::mem::take(&mut state.waiters)
        };
        drop(waiters);
    }

    fn acquire(&self) -> Result<T, Unavailable> {
        // Prepare the one-shot handoff outside the critical section.
        let (sender, receiver) = mpsc::channel();
        {
            let mut state = self.slot_state();
            if state.closed {
                return Err(Unavailable::Closed);
            }
            if let Some(handle) = state.handle.take() {
                return Ok(handle);
            }
            if state.waiters.len() >= MAX_WAITERS {
                return Err(Unavailable::Busy);
            }
            state.waiters.push(sender);
        }
        let handle =
            checked_operation!(ThreadWait, receiver.recv()).map_err(|_| Unavailable::Closed)?;
        // Close can overtake an in-transit grant.
        if self.slot_state().closed {
            return Err(Unavailable::Closed);
        }
        Ok(handle)
    }

    fn release(&self, mut handle: T) {
        loop {
            let sender = {
                let mut state = self.slot_state();
                if state.waiters.is_empty() {
                    state.handle = Some(handle);
                    return;
                }
                state.waiters.remove(0)
            };
            match sender.send(handle) {
                Ok(()) => return,
                Err(error) => handle = error.0,
            }
        }
    }

    pub(super) fn with<R>(&self, use_handle: impl FnOnce(&mut T) -> R) -> Result<R, Unavailable> {
        struct Return<'a, T>(&'a Slot<T>, Option<T>);
        impl<T> Drop for Return<'_, T> {
            fn drop(&mut self) {
                self.0.release(self.1.take().unwrap());
            }
        }
        let mut grant = Return(self, Some(self.acquire()?));
        Ok(use_handle(grant.1.as_mut().unwrap()))
    }
}

#[cfg(test)]
impl<T> Slot<T> {
    pub(super) fn waiting(&self) -> usize {
        self.slot_state().waiters.len()
    }
}

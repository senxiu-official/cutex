//! Opportunistic, bounded per-process work. The normal scheduler remains the
//! recovery mechanism if the queue is full, stopped or the process restarts.
use super::*;
use cutex::asks::{
    automatic_gate::resume::{subscribe, Reopen, Subscription},
    pause_admission,
};
use std::sync::{mpsc, Arc};

type SendGate = Arc<dyn Fn(&Reopen) -> anyhow::Result<Push> + Send + Sync>;

pub(super) fn start() {
    static STARTED: OnceLock<Option<Subscription>> = OnceLock::new();
    STARTED.get_or_init(|| {
        let runtime = super::super::asks_runtime::ManagementAskRuntime::default();
        let send: SendGate = Arc::new(move |hint| {
            runtime.set_native_tool_gate(
                hint.session(),
                false,
                false,
                hint.generation(),
                Some(hint.stamp()),
                Some(hint),
            )
        });
        let result = AskStore::open_default().and_then(|store| launch(store, send));
        match result {
            Ok((guard, _threads)) => Some(guard),
            Err(e) => {
                eprintln!("project resume worker unavailable: {e:#}");
                None
            }
        }
    });
}

pub(super) fn launch(
    store: AskStore,
    send: SendGate,
) -> anyhow::Result<(Subscription, Vec<std::thread::JoinHandle<()>>)> {
    let (guard, rx) = subscribe(&store)?;
    let rx = Arc::new(Mutex::new(rx));
    let mut threads = Vec::new();
    for _ in 0..2 {
        let (rx, store, send) = (rx.clone(), store.clone(), send.clone());
        threads.push(
            std::thread::Builder::new()
                .name("project-gate".into())
                .spawn(move || {
                    while let Some(hint) = receive(&rx) {
                        run(&store, &hint, &send);
                    }
                })?,
        );
    }
    Ok((guard, threads))
}

fn receive(rx: &Mutex<mpsc::Receiver<Reopen>>) -> Option<Reopen> {
    rx.lock().ok()?.recv().ok()
}

// No lock is held across the adapter. The scheduler and both workers
// participate, even when a projection was read before the resume commit.
pub(super) struct Flight(String);
fn flights() -> &'static Mutex<std::collections::HashSet<String>> {
    static FLIGHTS: OnceLock<Mutex<std::collections::HashSet<String>>> = OnceLock::new();
    FLIGHTS.get_or_init(Default::default)
}
impl Flight {
    pub(super) fn claim(id: &str) -> Option<Self> {
        flights()
            .lock()
            .ok()?
            .insert(id.to_owned())
            .then(|| Self(id.to_owned()))
    }
}
impl Drop for Flight {
    fn drop(&mut self) {
        if let Ok(mut ids) = flights().lock() {
            ids.remove(&self.0);
        }
    }
}

fn run(store: &AskStore, hint: &Reopen, send: &SendGate) {
    for attempt in 0..24 {
        if hint.expired() {
            return;
        }
        match once(store, hint, send) {
            Err(e) if hint.claimed().is_none() && pause_admission::is_deferred(&e) => {}
            Err(e) => {
                eprintln!(
                    "project resume gate of {} deferred to scheduler: {e:#}",
                    hint.session()
                );
                return;
            }
            Ok(()) => return,
        }
        // Only pre-set local contention reaches here. A retry takes a
        // fresh snapshot, connection fence, inspect token and permission.
        let delay = Duration::from_millis((5u64 << attempt.min(4)).min(65));
        checked_operation!(RetrySleep, std::thread::sleep(delay));
    }
}

fn once(store: &AskStore, hint: &Reopen, send: &SendGate) -> anyhow::Result<()> {
    let id = hint.session();
    let _flight = Flight::claim(id).ok_or(pause_admission::Deferred)?;
    let revision = pushed()
        .lock()
        .map_err(|_| anyhow::anyhow!("gate state poisoned"))?
        .revision;
    if !hint.current(store)? {
        return Ok(());
    }
    let Some(row) = cutex::session::store::shared_session_row(id)? else {
        return Ok(());
    };
    if row.runtime_generation != hint.generation()
        || row.workspace_migration_id.is_some()
        || row.claude_session.is_some()
        || row.dsh_session.is_some()
        || hint.expired()
    {
        return Ok(());
    }
    let mut demand = Demand {
        generation: Some(hint.generation()),
        tools: false,
        automatic: false,
        workflow_generation: None,
        pending: None,
        stamp: hint.stamp(),
    };
    {
        let state = pushed()
            .lock()
            .map_err(|_| anyhow::anyhow!("gate state poisoned"))?;
        if state.revision != revision
            || state.schedule.cooling_down(id, &demand, Instant::now())
            || state.schedule.has_reply_for(id, &demand)
        {
            return Ok(());
        }
    }
    let result = send(hint);
    if let Some(claim) = hint.claimed() {
        demand.stamp = claim;
        if matches!(result, Ok(Push::Set)) {
            if let Err(e) = hint.finish(store) {
                eprintln!("project resume reply of {id} deferred to scheduler: {e:#}");
            }
        }
    }
    let mut state = pushed()
        .lock()
        .map_err(|_| anyhow::anyhow!("gate state poisoned"))?;
    if state.revision != revision {
        state.confirmed.remove(id);
        return Ok(());
    }
    match result {
        Ok(Push::Set) => {
            state.schedule.forget(id);
            state.stamps.remove(id);
            state
                .confirmed
                .insert(id.to_owned(), (Some(hint.generation()), false, false));
            state.last_resume.insert(id.to_owned(), Instant::now());
        }
        Ok(_) => {}
        Err(e) => {
            state.confirmed.remove(id);
            if !pause_admission::is_deferred(&e) {
                state
                    .schedule
                    .failed(id.to_owned(), demand, true, Instant::now());
            }
            return Err(e);
        }
    }
    Ok(())
}

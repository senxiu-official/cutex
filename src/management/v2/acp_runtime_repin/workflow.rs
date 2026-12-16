use super::{Fault, Pending, Pin};

const IDLE_WAIT: i64 = 15 * 60;
const PROBE_WAIT: i64 = 45;
const RESTART_WAIT: i64 = 3 * 60;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Idle {
    Yes,
    Busy,
    Unavailable,
}

pub(super) struct Occurrence {
    pub pin: Pin,
    pub generation: u64,
    pub bound: bool,
    pub live: bool,
    pub intended_online: bool,
}

pub(super) trait Runtime {
    fn occurrence(&mut self) -> Result<Occurrence, Fault>;
    fn idle(&mut self) -> Idle;
    fn verify(&mut self, pin: &Pin, check_selected: bool) -> Result<(), Fault>;
    fn checkpoint(&mut self, pending: &Pending) -> Result<(), Fault>;
    fn stop(&mut self, occurrence: &Occurrence) -> Result<(), Fault>;
    fn commit(&mut self, occurrence: &Occurrence, target: &Pin) -> Result<(), Fault>;
    fn start(&mut self, request_suffix: &str) -> Result<(), Fault>;
    fn restore_online_intent(&mut self) -> Result<(), Fault>;
}

pub(super) enum Progress {
    Waiting,
    Done,
    Failed(Fault),
}

fn start_window(pending: &mut Pending, occurrence: &Occurrence, now: i64) {
    pending.restart_generation = Some(occurrence.generation);
    pending.restart_at = Some(now);
}

fn wait_for_idle(
    runtime: &mut impl Runtime,
    pending: &mut Pending,
    now: i64,
) -> Result<bool, Fault> {
    match runtime.idle() {
        Idle::Yes => {
            pending.probe_failed_at = None;
            Ok(true)
        }
        Idle::Busy => {
            pending.probe_failed_at = None;
            if now >= pending.request_time() + IDLE_WAIT {
                return Err(Fault::new(
                    "acp_repin_idle_timeout",
                    "the runtime did not become idle before the repin deadline",
                ));
            }
            pending.retry_at = Some(now + 2);
            Ok(false)
        }
        Idle::Unavailable => {
            let since = *pending.probe_failed_at.get_or_insert(now);
            if now >= since + PROBE_WAIT {
                return Err(Fault::new(
                    "acp_repin_idle_unavailable",
                    "the runtime could not confirm it was idle",
                ));
            }
            pending.retry_at = Some(now + 5);
            Ok(false)
        }
    }
}

fn switch(runtime: &mut impl Runtime, pending: &mut Pending, now: i64) -> Result<bool, Fault> {
    let mut current = runtime.occurrence()?;
    let target = pending.new_pin()?.clone();
    let applied = current.pin == target;
    if applied && current.live {
        if pending.restart_generation.is_some() {
            runtime.start("online")?;
        }
        return Ok(true);
    }
    if !applied && pending.old_pin.as_ref() != Some(&current.pin) {
        return Err(Fault::new(
            "acp_repin_pin_changed",
            "the session pin changed during the repin",
        ));
    }
    if current.live {
        if pending
            .restart_generation
            .is_some_and(|generation| current.generation != generation)
        {
            return Err(Fault::new(
                "acp_repin_occurrence_changed",
                "a different runtime is already online",
            ));
        }
        if !wait_for_idle(runtime, pending, now)? {
            return Ok(false);
        }
    }
    runtime.verify(
        &target,
        !pending.use_previous && pending.restart_generation.is_none(),
    )?;
    if pending.restart_generation.is_none() && (current.live || current.intended_online) {
        start_window(pending, &current, now);
        runtime.checkpoint(pending)?;
    }
    if current.bound {
        runtime.stop(&current)?;
        current = runtime.occurrence()?;
    }
    if !applied {
        runtime.commit(&current, &target)?;
    }
    if pending.restart_generation.is_some() {
        runtime.start("online")?;
    }
    Ok(true)
}

fn rollback(runtime: &mut impl Runtime, pending: &Pending) -> Result<(), Fault> {
    let prior = pending.old_pin.as_ref().ok_or_else(|| {
        Fault::new(
            "acp_repin_previous_missing",
            "the previous binding was not recorded",
        )
    })?;
    let mut current = runtime.occurrence()?;
    runtime.verify(prior, false)?;
    if &current.pin == prior && current.live {
        runtime.restore_online_intent()?;
        return runtime.start("rollback-online");
    }
    if &current.pin != prior && pending.target_pin.as_ref() != Some(&current.pin) {
        return Err(Fault::new(
            "acp_repin_pin_changed",
            "the current binding no longer belongs to this repin",
        ));
    }
    if current.bound {
        if current.live && runtime.idle() != Idle::Yes {
            return Err(Fault::retry(
                "acp_repin_rollback_busy",
                "the runtime is not confirmed idle for rollback",
            ));
        }
        runtime.stop(&current)?;
        current = runtime.occurrence()?;
    }
    if &current.pin != prior {
        runtime.commit(&current, prior)?;
    }
    runtime.restore_online_intent()?;
    runtime.start("rollback-online")
}

pub(super) fn advance(runtime: &mut impl Runtime, pending: &mut Pending, now: i64) -> Progress {
    pending.retry_at = None;
    if pending.rollback.is_none() {
        let deadline = pending.restart_at.map_or_else(
            || pending.request_time() + IDLE_WAIT,
            |start| start + RESTART_WAIT,
        );
        let failure = match switch(runtime, pending, now) {
            Ok(true) => return Progress::Done,
            Ok(false) if now < deadline => return Progress::Waiting,
            Ok(false) => Fault::new(
                "acp_repin_idle_timeout",
                "the runtime did not become idle before the repin deadline",
            ),
            Err(error) if error.retryable && now < deadline => {
                pending.retry_at = Some(now + 5);
                return Progress::Waiting;
            }
            Err(error)
                if error.retryable
                    && pending.restart_generation.is_some()
                    && !pending.restart_expired_retry =>
            {
                pending.restart_expired_retry = true;
                pending.retry_at = Some(now + 5);
                return Progress::Waiting;
            }
            Err(error) => error,
        };
        if pending.restart_generation.is_none() {
            return Progress::Failed(failure);
        }
        pending.rollback = Some(failure);
        pending.rollback_at = Some(now);
    }
    // The rollback decision must survive a daemon exit before the next effect.
    if runtime.checkpoint(pending).is_err() {
        pending.retry_at = Some(now + 5);
        return Progress::Waiting;
    }
    let cause = pending.rollback.as_ref().unwrap();
    match rollback(runtime, pending) {
        Ok(()) => Progress::Failed(Fault::result("acp_repin_failed_rolled_back", cause, None)),
        Err(error)
            if error.retryable && now < pending.rollback_at.unwrap_or(now) + RESTART_WAIT =>
        {
            pending.retry_at = Some(now + 5);
            Progress::Waiting
        }
        Err(error) if error.retryable && !pending.rollback_expired_retry => {
            pending.rollback_expired_retry = true;
            pending.retry_at = Some(now + 5);
            Progress::Waiting
        }
        Err(error) => Progress::Failed(Fault::result(
            "acp_repin_rollback_failed",
            cause,
            Some(error),
        )),
    }
}

#[cfg(test)]
mod tests;

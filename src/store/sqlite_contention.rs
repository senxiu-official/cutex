use rusqlite::{Error, ErrorCode};
use std::time::{Duration, Instant};

// SQLite's configured sleep budget is not a wall-clock deadline. On EVA,
// Windows timer granularity made a 10 s budget take about 14.3 s.
pub(crate) const RUNTIME_BUSY_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug)]
struct RuntimePhase {
    name: &'static str,
    elapsed_ms: u128,
}

impl std::fmt::Display for RuntimePhase {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "runtime_phase={} elapsed_ms={}", self.name, self.elapsed_ms)
    }
}

#[derive(Debug)]
struct Contention {
    store: &'static str,
    phase: &'static str,
    mode: &'static str,
    busy_timeout_ms: u128,
    extended: i32,
}

impl std::fmt::Display for Contention {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter,
            "sqlite_contention store={} phase={} transaction={} busy_timeout_ms={} sqlite_code={} sqlite_extended_code={}",
            self.store, self.phase, self.mode, self.busy_timeout_ms, self.extended, self.extended)
    }
}

fn extended_code(error: &anyhow::Error) -> Option<i32> {
    error.chain().find_map(|cause| match cause.downcast_ref::<Error>() {
        Some(Error::SqliteFailure(code, _))
            if matches!(code.code, ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) =>
        {
            Some(code.extended_code)
        }
        _ => None,
    })
}

/// A safe diagnostic without SQLite error text, filenames or SQL parameters.
pub fn describe(error: &anyhow::Error) -> Option<String> {
    let mut description = if let Some(context) = error.downcast_ref::<Contention>() {
        context.to_string()
    } else {
        let code = extended_code(error)?;
        format!("sqlite_contention store=unknown phase=unknown transaction=unknown busy_timeout_ms=unknown sqlite_code={code} sqlite_extended_code={code}")
    };
    if let Some(phase) = error.downcast_ref::<RuntimePhase>() {
        description.push(' ');
        description.push_str(&phase.to_string());
    }
    Some(description)
}

/// Record the innermost timed runtime phase only for SQLite contention.
#[doc(hidden)]
pub fn runtime_phase<T>(result: anyhow::Result<T>, name: &'static str, started: Instant) -> anyhow::Result<T> {
    result.map_err(|error| {
        if error.downcast_ref::<RuntimePhase>().is_none() && extended_code(&error).is_some() {
            return error.context(RuntimePhase { name, elapsed_ms: started.elapsed().as_millis() });
        }
        error
    })
}

pub(crate) fn is_busy(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        matches!(cause.downcast_ref::<Error>(), Some(Error::SqliteFailure(code, _))
            if code.code == ErrorCode::DatabaseBusy)
    })
}

pub(crate) fn is_busy_at(error: &anyhow::Error, store: &str, phase: &str) -> bool {
    error.downcast_ref::<Contention>()
        .is_some_and(|context| context.store == store && context.phase == phase)
        && is_busy(error)
}

/// Attach diagnostics without logging under a store or runtime lock. The
/// caller supplies the timeout set on the connection that ran this phase.
pub(crate) fn context<T>(
    result: anyhow::Result<T>,
    store: &'static str,
    phase: &'static str,
    mode: &'static str,
    busy_timeout_ms: u128,
) -> anyhow::Result<T> {
    result.map_err(|error| {
        if error.downcast_ref::<Contention>().is_none() {
            if let Some(extended) = extended_code(&error) {
                return error.context(Contention { store, phase, mode, busy_timeout_ms, extended });
            }
        }
        error
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sqlite_error(code: i32) -> anyhow::Error {
        Error::SqliteFailure(rusqlite::ffi::Error::new(code), Some("private SQLite message".into())).into()
    }

    #[test]
    fn innermost_store_and_runtime_phase_win() {
        let started = Instant::now();
        let inner = context::<()>(Err(sqlite_error(rusqlite::ffi::SQLITE_BUSY_RECOVERY)),
            "sessions", "begin", "immediate", 10000);
        let elapsed = runtime_phase(inner, "stock_claim", started);
        let nested = context(elapsed, "other", "other", "deferred", 0);
        let error = runtime_phase(nested, "outer_runtime", started).unwrap_err();
        let summary = describe(&error).unwrap();
        assert!(summary.starts_with("sqlite_contention store=sessions phase=begin transaction=immediate busy_timeout_ms=10000 sqlite_code=261 sqlite_extended_code=261 runtime_phase=stock_claim elapsed_ms="));
        assert!(!summary.contains("private SQLite message"));
        assert!(is_busy(&error));
    }

    #[test]
    fn unlabelled_contention_is_unknown_and_unrelated_errors_are_ignored() {
        let locked = sqlite_error(rusqlite::ffi::SQLITE_LOCKED);
        assert_eq!(describe(&locked).as_deref(), Some("sqlite_contention store=unknown phase=unknown transaction=unknown busy_timeout_ms=unknown sqlite_code=6 sqlite_extended_code=6"));
        assert!(!is_busy(&locked));
        let other = sqlite_error(rusqlite::ffi::SQLITE_CONSTRAINT);
        let error = context::<()>(Err(other), "sessions", "begin", "immediate", 10000).unwrap_err();
        assert!(describe(&error).is_none());
        assert!(!is_busy(&error));
    }
}

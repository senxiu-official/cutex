//! Private, handler-side wait adapters. All entry points do IO and must run
//! outside management locks. No user-supplied authority or executable commands.
use super::external::{Cancel, Context, FileMode, Outcome, Spec};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{path::PathBuf, time::Duration};

mod access;
mod http;
#[cfg(target_os = "linux")]
#[path = "external_watch/linux.rs"]
mod os;
#[cfg(windows)]
#[path = "external_watch/windows.rs"]
mod os;
#[cfg(all(test, any(target_os = "linux", windows)))]
mod tests;

type Check<T> = Result<T, &'static str>;
const DENIED: &str = "watchPermissionDenied";
const INVALID: &str = "watchInvalidCondition";
const PROCESS: &str = "watchProcessUnverified";
const IO: &str = "watchUnavailable";
const STALE: &str = "watchBaselineInvalid";

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(deny_unknown_fields)]
struct Stamp {
    volume: u64,
    file: u64,
    size: u64,
    modified: i64,
    fraction: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Baseline {
    binding: String,
    state: State,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, tag = "kind")]
enum State {
    File {
        #[serde(deserialize_with = "Deserialize::deserialize")]
        stamp: Option<Stamp>,
    },
    Process {
        boot: String,
    },
    Http,
}

// The registration and the allowed absolute path are resolved again at
// recovery. A different service, workspace or operation cannot inherit a wait.
#[derive(Serialize, PartialEq, Eq, Debug)]
enum Target {
    File {
        root: PathBuf,
        relative: PathBuf,
    },
    Process {
        pid: u32,
        started: u64,
    },
    Http {
        registration: String,
        endpoint: http::Endpoint,
    },
}

fn binding(ctx: &Context, spec: &Spec, target: &Target) -> String {
    crate::approvals::request_digest(&json!([
        "watch-v1",
        ctx.attempt.owner_session_id,
        ctx.attempt.attempt_id,
        ctx.operation_id,
        spec,
        target
    ]))
}

fn left(ctx: &Context) -> Duration {
    (ctx.deadline_at - Utc::now())
        .to_std()
        .unwrap_or_default()
        .min(Duration::from_secs(ctx.timeout_seconds as u64))
}

fn check(ctx: &Context, cancel: &Cancel) -> Option<Outcome> {
    if cancel.is_cancelled() {
        Some(Outcome::Cancelled)
    } else if left(ctx).is_zero() {
        Some(Outcome::Timeout)
    } else {
        None
    }
}

pub(super) fn prepare(ctx: &Context, spec: &Spec) -> Check<Value> {
    if !(1..=86_400).contains(&ctx.timeout_seconds) || ctx.operation_id.is_empty() {
        return Err(INVALID);
    }
    #[cfg(any(target_os = "linux", windows))]
    return capture(ctx, spec, &access::resolve(ctx, spec)?);
    #[cfg(not(any(target_os = "linux", windows)))]
    Err(IO)
}

#[cfg(any(target_os = "linux", windows))]
fn capture(ctx: &Context, spec: &Spec, target: &Target) -> Check<Value> {
    let state = match target {
        Target::File { root, relative } => State::File {
            stamp: os::Parent::open(root, relative)?.stamp()?,
        },
        Target::Process { pid, started } => {
            let process = os::process(*pid)?.ok_or(PROCESS)?;
            if process.started != *started {
                return Err(PROCESS);
            }
            State::Process { boot: os::boot()? }
        }
        Target::Http { .. } => State::Http,
    };
    serde_json::to_value(Baseline {
        binding: binding(ctx, spec, target),
        state,
    })
    .map_err(|_| STALE)
}

pub(super) fn run(ctx: &Context, spec: &Spec, baseline: &Value, cancel: &Cancel) -> Outcome {
    if let Some(outcome) = check(ctx, cancel) {
        return outcome;
    }
    #[cfg(any(target_os = "linux", windows))]
    return observe(ctx, spec, baseline, cancel, || access::resolve(ctx, spec))
        .unwrap_or_else(Outcome::Failed);
    #[cfg(not(any(target_os = "linux", windows)))]
    Outcome::Failed(IO)
}

#[cfg(any(target_os = "linux", windows))]
fn observe(
    ctx: &Context,
    spec: &Spec,
    baseline: &Value,
    cancel: &Cancel,
    resolve: impl Fn() -> Check<Target>,
) -> Check<Outcome> {
    let baseline: Baseline = serde_json::from_value(baseline.clone()).map_err(|_| STALE)?;
    let target = resolve()?;
    if baseline.binding != binding(ctx, spec, &target) {
        return Err(STALE);
    }
    let authorize = || {
        if resolve()? == target {
            Ok(())
        } else {
            Err(DENIED)
        }
    };
    if let Some(done) = check(ctx, cancel) {
        return Ok(done);
    }
    let outcome = match (&target, baseline.state, spec) {
        (Target::Process { pid, started }, State::Process { boot }, Spec::ProcessExit { .. }) => {
            if boot == os::boot()? {
                if let Some(process) = os::process(*pid)? {
                    if process.started == *started {
                        process.wait(ctx, cancel)?;
                    }
                }
            }
            Outcome::Satisfied
        }
        (Target::File { root, relative }, State::File { stamp }, Spec::File { mode, .. }) => {
            let signal = os::Signal::new(cancel)?;
            loop {
                if let Some(done) = check(ctx, cancel) {
                    return Ok(done);
                }
                // Arm first, then inspect the target. Changes between declaration,
                // handoff, restart and subscription are covered by this read.
                let parent = os::Parent::open(root, relative)?;
                let mut watch = parent.watch()?;
                let now = parent.stamp()?;
                drop(parent);
                if match mode {
                    FileMode::Exists => now.is_some(),
                    FileMode::Changed => stamp != now,
                } {
                    break Outcome::Satisfied;
                }
                watch.wait(ctx, &signal)?;
                if let Some(done) = check(ctx, cancel) {
                    return Ok(done);
                }
                authorize()?;
            }
        }
        (Target::Http { endpoint, .. }, State::Http, Spec::Http { .. }) => {
            http::watch(ctx, cancel, endpoint, &authorize)?
        }
        _ => return Err(STALE),
    };
    if let Some(done) = check(ctx, cancel) {
        return Ok(done);
    }
    authorize()?;
    Ok(check(ctx, cancel).unwrap_or(outcome))
}

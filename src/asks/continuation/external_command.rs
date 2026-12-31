//! Privately executed command waits. All entry points run outside AskStore and
//! management locks. Core owns transactional admission and the durable start
//! claim. An exclusive operation directory is a second no-replay fence.
use super::external::{Cancel, Context, Outcome, Spec};
use crate::platform::lock_accounting::checked_operation;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
#[cfg(any(not(windows), test))]
use std::process::Command;
#[cfg(not(windows))]
use std::process::{Child, Stdio};
use std::time::Instant;
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    time::Duration,
};

mod output;
mod retire;
pub(super) use retire::retire;
#[cfg(target_os = "linux")]
#[path = "external_command/linux.rs"]
mod platform;
#[cfg(windows)]
#[path = "external_command/windows.rs"]
mod platform;
#[cfg(not(any(target_os = "linux", windows)))]
#[path = "external_command/unsupported.rs"]
mod platform;
mod policy;
mod slots;

type Check<T> = Result<T, &'static str>;
const IO: &str = "commandReceiptUnavailable";
const ISOLATION: &str = "commandIsolationUnavailable";
const IDENTITY: &str = "commandIdentityUnverified";
const CHANGED: &str = "commandAuthorizationChanged";

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(super) fn prepare(ctx: &Context, spec: &Spec) -> Check<Value> {
    let limits =
        crate::config::external_command_limits().map_err(|_| "commandLimitsUnavailable")?;
    if ctx.timeout_seconds == 0 || ctx.timeout_seconds > limits.timeout_seconds {
        return Err("commandTimeoutOutOfRange");
    }
    let launch = policy::authorize(ctx, spec)?;
    platform::available()?;
    Ok(launch.proof)
}

fn directory(ctx: &Context) -> Check<PathBuf> {
    if ctx.operation_id.is_empty() {
        return Err(IO);
    }
    let root = crate::config::paths::runtime_dir().map_err(|_| IO)?;
    Ok(root
        .join("continuation-commands")
        .join(digest(ctx.operation_id.as_bytes())))
}

fn claim(dir: &Path, binding: &str) -> Check<()> {
    let parent = dir.parent().ok_or(IO)?;
    fs::create_dir_all(parent).map_err(|_| IO)?;
    if !parent.symlink_metadata().is_ok_and(|m| m.is_dir()) {
        return Err(IO);
    }
    let builder = fs::DirBuilder::new();
    #[cfg(unix)]
    let builder = {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = builder;
        builder.mode(0o700);
        builder
    };
    // The compact fence outlives the operation directory, including when an
    // older AskStore snapshot still refers to this operation.
    retire::check_fence(dir)?;
    builder.create(dir).map_err(|_| IO)?;
    retire::check_fence(dir)?;
    #[cfg(windows)]
    crate::platform::private_fs::secure_directory(dir).map_err(|_| IO)?;
    #[cfg(unix)]
    File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(|_| IO)?;
    crate::config::atomic::write_private_pretty_json_atomic(
        &dir.join("start.json"),
        &binding,
        "command claim",
    )
    .map_err(|_| IO)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    binding: String,
    finished_at: chrono::DateTime<Utc>,
    exit_code: Option<i32>,
    tail: String,
}
fn binding(ctx: &Context, spec: &Spec, baseline: &Value) -> Check<String> {
    serde_json::to_vec(&(ctx, spec, baseline))
        .map(|data| digest(&data))
        .map_err(|_| IO)
}

pub(super) fn recover(ctx: &Context, spec: &Spec, baseline: &Value) -> Outcome {
    let Ok(dir) = directory(ctx) else {
        return Outcome::Interrupted;
    };
    recover_in(&dir, ctx, spec, baseline)
}

fn recover_in(dir: &Path, ctx: &Context, spec: &Spec, baseline: &Value) -> Outcome {
    if !dir.symlink_metadata().is_ok_and(|m| m.is_dir()) {
        return Outcome::Interrupted;
    }
    let Ok(expected) = binding(ctx, spec, baseline) else {
        return Outcome::Interrupted;
    };
    if read_json::<String>(&dir.join("start.json")).as_ref() != Some(&expected) {
        return Outcome::Interrupted;
    }
    // Never locate a process by PID. Only the exact previously recorded tree
    // may be stopped. Missing or ambiguous results are terminal interruptions.
    if platform::recover(dir).is_err() {
        return Outcome::Interrupted;
    }
    let Some(receipt) = read_json::<Receipt>(&dir.join("result.json")) else {
        return Outcome::Interrupted;
    };
    if receipt.binding != expected
        || receipt.finished_at >= ctx.deadline_at
        || receipt.tail.len() > output::MAX
    {
        return Outcome::Interrupted;
    }
    Outcome::Command {
        exit_code: receipt.exit_code,
        tail: output::sanitize(&receipt.tail),
    }
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Option<T> {
    if !path
        .symlink_metadata()
        .is_ok_and(|m| m.is_file() && m.len() < 65536)
    {
        return None;
    }
    // Bound the read itself even if this receipt grows after the metadata
    // check. A truncated JSON prefix must never count as a complete receipt.
    use std::io::Read;
    let mut bytes = Vec::new();
    File::open(path).ok()?.take(65536).read_to_end(&mut bytes).ok()?;
    if bytes.len() >= 65536 {
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}

fn remaining(ctx: &Context) -> Duration {
    (ctx.deadline_at - Utc::now()).to_std().unwrap_or_default()
}

#[cfg(test)]
pub(super) fn run(ctx: &Context, spec: &Spec, baseline: &Value, cancel: &Cancel) -> Outcome {
    run_measured(ctx, spec, baseline, cancel).0
}

/// Only the active command wait counts. Setup failures return zero, and a
/// later cleanup or receipt error does not erase time already spent waiting.
pub(super) fn run_measured(
    ctx: &Context,
    spec: &Spec,
    baseline: &Value,
    cancel: &Cancel,
) -> (Outcome, Duration) {
    let mut waited = Duration::ZERO;
    let result = run_inner(ctx, spec, baseline, cancel, &mut waited);
    (result, waited)
}

fn run_inner(
    ctx: &Context,
    spec: &Spec,
    baseline: &Value,
    cancel: &Cancel,
    waited: &mut Duration,
) -> Outcome {
    if cancel.is_cancelled() {
        return Outcome::Cancelled;
    }
    let Ok(dir) = directory(ctx) else {
        return Outcome::Failed(IO);
    };
    let _permit = match slots::acquire(ctx, cancel) {
        Ok(p) => p,
        Err(outcome) => return outcome,
    };
    let launch = match policy::authorize(ctx, spec) {
        Ok(value) if value.proof == *baseline => value,
        Ok(_) => return Outcome::Failed(CHANGED),
        Err(code) => return Outcome::Failed(code),
    };
    if cancel.is_cancelled() {
        return Outcome::Cancelled;
    }
    if remaining(ctx).is_zero() {
        return Outcome::Timeout;
    }
    let Ok(binding) = binding(ctx, spec, baseline) else {
        return Outcome::Failed(IO);
    };
    if claim(&dir, &binding).is_err() {
        return if dir.exists() {
            Outcome::Interrupted
        } else {
            Outcome::Failed(IO)
        };
    }
    let result = execute_inner(&dir, launch, ctx, cancel, waited).unwrap_or_else(Outcome::Failed);
    if let Outcome::Command { exit_code, tail } = &result {
        let finished_at = Utc::now();
        if finished_at >= ctx.deadline_at {
            return Outcome::Timeout;
        }
        let receipt = Receipt {
            finished_at,
            binding,
            exit_code: *exit_code,
            tail: tail.clone(),
        };
        if crate::config::atomic::write_private_pretty_json_atomic(
            &dir.join("result.json"),
            &receipt,
            "command result",
        )
        .is_err()
        {
            return Outcome::Interrupted;
        }
    }
    result
}

fn execute_inner(
    dir: &Path,
    launch: policy::Launch,
    ctx: &Context,
    cancel: &Cancel,
    waited: &mut Duration,
) -> Check<Outcome> {
    let tree = platform::Tree::create(dir)?;
    #[cfg(not(windows))]
    let mut command = tree.command(&launch)?;
    let (reader, writer) = std::io::pipe().map_err(|_| "commandPipeUnavailable")?;
    #[cfg(not(windows))]
    command
        .env_clear()
        .args(&launch.argv[1..])
        .stdin(Stdio::null())
        .stdout(writer.try_clone().map_err(|_| "commandPipeUnavailable")?)
        .stderr(writer);
    let tail = output::drain(reader)?;
    let (tx, rx) = crossbeam_channel::bounded(1);
    let stop = tx.clone();
    cancel.on_cancel(move || {
        let _ = stop.try_send(None);
    });
    if cancel.is_cancelled() {
        return Ok(Outcome::Cancelled);
    }
    if remaining(ctx).is_zero() {
        return Ok(Outcome::Timeout);
    }
    // Reserve a waiter before launch. A thread allocation failure must not
    // leave behind a child without anyone responsible for reaping it.
    #[cfg(not(windows))]
    let (send, receive) = crossbeam_channel::bounded::<Child>(1);
    #[cfg(windows)]
    let (send, receive) = crossbeam_channel::bounded::<platform::Worker>(1);
    // Only this waiter reaps the direct child. The independent group/job
    // handle also covers children that outlive their original process.
    std::thread::Builder::new()
        .name("command-exit".into())
        .spawn(move || {
            let Ok(mut child) = receive.recv() else {
                return;
            };
            let status = checked_operation!(ProcessWait, child.wait());
            let _ = tx.try_send(Some(status));
        })
        .map_err(|_| "commandWaitUnavailable")?;
    if cancel.is_cancelled() {
        return Ok(Outcome::Cancelled);
    }
    if remaining(ctx).is_zero() {
        return Ok(Outcome::Timeout);
    }
    #[cfg(not(windows))]
    let child = {
        let child = tree.start(&mut command)?;
        drop(command);
        child
    };
    #[cfg(windows)]
    let child = tree.start(&launch, writer)?;
    if let Err(mut err) = send.send(child) {
        tree.stop()?;
        let _ = checked_operation!(ProcessWait, err.0.wait());
        return Err("commandWaitFailed");
    }
    let left = remaining(ctx);
    let started = Instant::now();
    let result = rx.recv_timeout(left);
    *waited = started.elapsed().min(left);
    tree.stop()?;
    let exit = match result {
        Ok(Some(Ok(status))) => status.code(),
        Ok(None) => return Ok(Outcome::Cancelled),
        Err(crossbeam_channel::RecvTimeoutError::Timeout) => return Ok(Outcome::Timeout),
        _ => return Err("commandWaitFailed"),
    };
    let tail = tail
        .recv_timeout(Duration::from_secs(2))
        .map_err(|_| "commandDrainFailed")??;
    if cancel.is_cancelled() {
        return Ok(Outcome::Cancelled);
    }
    if remaining(ctx).is_zero() {
        return Ok(Outcome::Timeout);
    }
    Ok(Outcome::Command {
        exit_code: exit,
        tail,
    })
}

#[cfg(test)]
mod tests;

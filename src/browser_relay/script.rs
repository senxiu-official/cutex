//! Browser script kernels (design 059 S2). The agent's JavaScript runs in a
//! Node process on this host, one per agent session, started on its first
//! `browser_script` call. The kernel holds no token and reaches nothing but
//! this broker: each browser step it asks for becomes an ordinary wire
//! command of the `browser` façade, sent back through Management with the
//! calling agent's own credential, so identity, active turn, approval,
//! leases and per-step idempotency apply to every step exactly as they do
//! to a direct tool call. Steps are admitted only while the script call
//! that started them is running. Variables live in the kernel process; an
//! idle kernel is reclaimed (pages and leases are not touched).
use crate::platform::lock_accounting::checked_operation;
use super::{auth, files, model::*};
use crate::{
    http::server::SimpleHttpRequest,
    management::{
        server::ManagementRequestContext,
        v2::request_idempotency::{BeginRequest, RequestIdempotencyRepository},
    },
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, Command, Stdio},
    sync::{atomic::{AtomicBool, Ordering}, mpsc, Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

const KERNEL_SOURCE: &str = concat!(include_str!("script_kernel.cjs"), "\n", include_str!("script_locator.cjs"));
/// Wall time of one `browser_script` call. Each step keeps its own 10 s
/// command deadline inside it; the façade waits a little longer than this.
pub const SCRIPT_BUDGET: Duration = Duration::from_secs(45);
/// A kernel whose agent's turn ended this long ago is reclaimed.
pub const IDLE_AFTER_TURN: Duration = Duration::from_secs(60);
/// Any kernel unused this long is reclaimed (a turn may never report its end).
pub const MAX_IDLE: Duration = Duration::from_secs(15 * 60);
/// Kernels on this host at once; the least recently used idle one makes room.
pub const MAX_KERNELS: usize = 8;
const MAX_CODE_BYTES: usize = 64 * 1024;
const MAX_LINE_BYTES: usize = 1024 * 1024;
const MAX_STEPS: usize = 200;
const START_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ScriptRequest {
    request_id: String,
    title: Option<String>,
    code: Option<String>,
    reset: Option<bool>,
}

struct Kernel {
    child: Child,
    stdin: ChildStdin,
    lines: mpsc::Receiver<String>,
    epoch: u64,
    runs: u64,
    has_read_content: bool,
    last_used: Instant,
}
impl Drop for Kernel {
    fn drop(&mut self) {
        // Our own child, by handle: never a process tree or a name match.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[derive(Default)]
struct Registry {
    kernels: HashMap<String, Arc<KernelSlot>>,
    epochs: HashMap<String, u64>,
    reaper: bool,
}
struct KernelSlot {
    epoch: u64,
    ready: OnceLock<std::result::Result<ReadyKernel, &'static str>>,
    turn_ended: Mutex<Option<Instant>>,
}
impl KernelSlot {
    fn kernel(&self) -> Option<&ReadyKernel> {
        self.ready.get().and_then(|result| result.as_ref().ok())
    }
}

struct ReadyKernel {
    // None while a caller owns the process. Only the handoff needs a lock.
    idle: Mutex<Option<Kernel>>,
    retired: AtomicBool,
}
impl ReadyKernel {
    fn take_idle(&self) -> Result<Option<Kernel>> {
        match self.idle.try_lock() {
            Ok(mut idle) => Ok(idle.take()),
            Err(std::sync::TryLockError::WouldBlock) => Ok(None),
            Err(_) => Err(RelayError::new("busy")),
        }
    }
}
fn registry() -> &'static Mutex<Registry> {
    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
    REGISTRY.get_or_init(Default::default)
}

/// The trusted end of an agent turn: the kernel stops being kept warm.
pub fn turn_completed(session: &str) {
    let slot = registry().lock().ok().and_then(|registry| registry.kernels.get(session).cloned());
    if let Some(slot) = slot {
        *slot.turn_ended.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
    }
}

/// Reclaim idle kernels. Busy kernels (a script call is running) are kept.
fn reap(now: Instant) {
    let Ok(mut registry) = registry().lock() else { return; };
    let mut expired = Vec::new();
    for (session, slot) in &registry.kernels {
        // Startup, running scripts and waiters all pin the slot.
        if Arc::strong_count(slot) != 1 { continue; }
        let Some(ready) = slot.kernel() else { continue; };
        let kernel = &ready.idle;
        let last_used = {
            let Ok(idle) = kernel.try_lock() else { continue; };
            let Some(process) = idle.as_ref() else { continue; };
            process.last_used
        };
        let ended = *slot.turn_ended.lock().unwrap_or_else(|e| e.into_inner());
        if ended.is_some_and(|at| now.saturating_duration_since(at) >= IDLE_AFTER_TURN)
            || now.saturating_duration_since(last_used) >= MAX_IDLE {
            expired.push(session.clone());
        }
    }
    let retired: Vec<_> = expired.into_iter().filter_map(|session| registry.kernels.remove(&session)).collect();
    drop(registry);
    drop(retired); // Child kill/wait never holds the host registry.
}

fn start_reaper(registry: &mut Registry) {
    if registry.reaper { return; }
    registry.reaper = true;
    std::thread::Builder::new()
        .name("browser-script-reaper".into())
        .spawn(|| loop {
            std::thread::sleep(Duration::from_secs(10));
            reap(Instant::now());
        })
        .ok();
}

/// The Node used for kernels: `CUTEX_BROWSER_SCRIPT_NODE`, else the Node the
/// DSH / Kimi runtime components already use. Same version rule as theirs.
pub fn node() -> Option<PathBuf> {
    static NODE: OnceLock<Mutex<Option<(Instant, Option<PathBuf>)>>> = OnceLock::new();
    let cache = NODE.get_or_init(Default::default);
    if let Some((at, found)) = cache.lock().ok()?.clone() {
        if at.elapsed() < Duration::from_secs(60) { return found; }
    }
    let found = node_candidates().into_iter().find(|path| {
        path.is_absolute() && path.is_file()
            && crate::components::dsh_runtime::node_version(path).is_ok_and(|v| crate::components::dsh_runtime::node_version_supported(&v))
    });
    if let Ok(mut cache) = cache.lock() { *cache = Some((Instant::now(), found.clone())); }
    found
}

fn node_candidates() -> Vec<PathBuf> {
    let mut candidates = Vec::new();
    if let Some(path) = crate::config::env::var_os("CUTEX_BROWSER_SCRIPT_NODE") {
        candidates.push(PathBuf::from(path));
    }
    candidates.extend(crate::components::dsh_runtime::selected_node());
    candidates.extend(crate::components::kimi_runtime::selected_node());
    candidates
}

fn kernel_file() -> anyhow::Result<PathBuf> {
    use anyhow::Context as _;
    let digest = format!("{:x}", Sha256::digest(KERNEL_SOURCE.as_bytes()));
    let dir = crate::config::paths::runtime_dir().context("kernel directory lookup")?.join("browser/script");
    std::fs::create_dir_all(&dir).context("kernel directory creation")?;
    let path = dir.join(format!("kernel-{}.cjs", &digest[..16]));
    if std::fs::read(&path).ok().as_deref() != Some(KERNEL_SOURCE.as_bytes()) {
        crate::config::atomic::write_private_bytes_atomic(&path, KERNEL_SOURCE.as_bytes()).context("kernel file publication")?;
    }
    Ok(path)
}

fn spawn(node: &Path, epoch: u64) -> anyhow::Result<Kernel> {
    use anyhow::Context as _;
    let file = kernel_file()?;
    let dir = file.parent().map(Path::to_path_buf).unwrap_or_default();
    let mut command = Command::new(node);
    command.arg("--max-old-space-size=256").arg(&file)
        .current_dir(&dir)
        // No daemon environment: no tokens, no Management URL, no proxies.
        .env_clear()
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null());
    for key in ["SystemRoot", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "TMPDIR", "LANG"] {
        if let Some(value) = std::env::var_os(key) { command.env(key, value); }
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
    }
    let mut child = checked_operation!(ProcessStart, command.spawn()).context("kernel process start")?;
    let stdin = child.stdin.take().ok_or_else(|| anyhow::anyhow!("kernel stdin"))?;
    let stdout = child.stdout.take().ok_or_else(|| anyhow::anyhow!("kernel stdout"))?;
    let (sender, lines) = mpsc::channel();
    std::thread::Builder::new().name("browser-script-kernel".into()).spawn(move || {
        let mut reader = BufReader::new(stdout);
        loop {
            let mut line = Vec::new();
            match reader.by_ref().take(MAX_LINE_BYTES as u64 + 1).read_until(b'\n', &mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) if line.len() > MAX_LINE_BYTES => break,
                Ok(_) => {
                    if sender.send(String::from_utf8_lossy(&line).into_owned()).is_err() { break; }
                }
            }
        }
    }).context("kernel reader thread")?;
    let kernel = Kernel { child, stdin, lines, epoch, runs: 0, has_read_content: false, last_used: Instant::now() };
    let deadline = Instant::now() + START_TIMEOUT;
    loop {
        let left = deadline.checked_duration_since(Instant::now()).ok_or_else(|| anyhow::anyhow!("kernel start timeout"))?;
        let line = checked_operation!(ThreadWait, kernel.lines.recv_timeout(left))
            .with_context(|| if file.is_file() { "kernel ready handshake" } else { "kernel file disappeared before ready" })?;
        if serde_json::from_str::<Value>(&line).is_ok_and(|v| v["t"] == "ready") { return Ok(kernel); }
    }
}

/// This session's kernel slot, started if needed.
fn kernel_for(session: &str) -> Result<Arc<KernelSlot>> {
    kernel_for_with(session, |epoch| {
        let node = node().ok_or_else(|| {
            #[cfg(test)]
            eprintln!("browser kernel unavailable at Node selection");
            RelayError::new("script_runtime_unavailable")
        })?;
        spawn(&node, epoch).map_err(|_error| {
            // Only the fixed stage label, never the OS error chain or the request.
            #[cfg(test)]
            eprintln!("browser kernel unavailable at {_error}");
            RelayError::new("script_runtime_unavailable")
        })
    })
}

fn kernel_for_with(session: &str, start: impl FnOnce(u64) -> Result<Kernel>) -> Result<Arc<KernelSlot>> {
    let (slot, retired) = {
        let mut registry = registry().lock().map_err(|_| RelayError::new("browser_unavailable"))?;
        if let Some(slot) = registry.kernels.get(session) {
            (slot.clone(), None)
        } else {
            let mut retired = None;
            if registry.kernels.len() >= MAX_KERNELS {
                let mut oldest: Option<(&String, Instant)> = None;
                for (key, slot) in &registry.kernels {
                    if Arc::strong_count(slot) != 1 { continue; }
                    let Some(ready) = slot.kernel() else { continue; };
                    let kernel = &ready.idle;
                    let Ok(idle) = kernel.try_lock() else { continue; };
                    let Some(process) = idle.as_ref() else { continue; };
                    if oldest.is_none_or(|(_, used)| process.last_used < used) {
                        oldest = Some((key, process.last_used));
                    }
                }
                let Some((idle, _)) = oldest else { return Err(RelayError::new("busy")); };
                let idle = idle.clone();
                retired = registry.kernels.remove(&idle);
            }
            let epoch = registry.epochs.get(session).copied().unwrap_or(0) + 1;
            registry.epochs.insert(session.to_string(), epoch);
            let slot = Arc::new(KernelSlot { epoch, ready: OnceLock::new(), turn_ended: Mutex::new(None) });
            registry.kernels.insert(session.to_string(), slot.clone());
            start_reaper(&mut registry);
            (slot, retired)
        }
    };
    drop(retired);
    // Same-session callers share startup; unrelated sessions never wait on it.
    let result = slot.ready.get_or_init(|| start(slot.epoch).map(|kernel| ReadyKernel {
        idle: Mutex::new(Some(kernel)), retired: AtomicBool::new(false),
    }).map_err(|error| error.code));
    if let Err(code) = result {
        detach_slot(session, &slot);
        return Err(RelayError::new(code));
    }
    // A reset during startup can precede publication of the retirement flag.
    let current = registry().lock().map_err(|_| RelayError::new("browser_unavailable"))?
        .kernels.get(session).is_some_and(|known| Arc::ptr_eq(known, &slot));
    if !current { return Err(RelayError::new("busy")); }
    Ok(slot)
}

fn detach_slot(session: &str, slot: &Arc<KernelSlot>) {
    if let Some(ready) = slot.kernel() { ready.retired.store(true, Ordering::Release); }
    let retired = registry().lock().ok().and_then(|mut registry| {
        if registry.kernels.get(session).is_some_and(|known| Arc::ptr_eq(known, slot)) {
            registry.kernels.remove(session)
        } else { None }
    });
    drop(retired);
}

#[cfg(test)]
pub(super) fn reset_for_test(session: &str) {
    reset(session);
}

fn reset(session: &str) -> u64 {
    let (retired, epoch) = {
        let Ok(mut registry) = registry().lock() else { return 0; };
        let retired = registry.kernels.remove(session);
        if let Some(ready) = retired.as_ref().and_then(|slot| slot.kernel()) {
            ready.retired.store(true, Ordering::Release);
        }
        (retired, registry.epochs.get(session).copied().unwrap_or(0))
    };
    drop(retired);
    epoch
}

/// Only a complete protocol reply makes a process safe for another run.
/// On timeout, loss or unwinding, detach before Kernel::drop kills and waits.
struct RunningKernel<'a> {
    session: &'a str,
    slot: &'a Arc<KernelSlot>,
    kernel: Option<Kernel>,
}

impl<'a> RunningKernel<'a> {
    fn acquire(session: &'a str, slot: &'a Arc<KernelSlot>, deadline: Instant) -> Result<Self> {
        let ready = slot.kernel().expect("kernel startup completed");
        loop {
            if Instant::now() >= deadline { return Err(RelayError::new("busy")); }
            let kernel = ready.take_idle()?;
            // A reset or failed run can retire this generation while we wait.
            if ready.retired.load(Ordering::Acquire) { return Err(RelayError::new("busy")); }
            if kernel.is_some() { return Ok(Self { session, slot, kernel }); }
            std::thread::sleep(Duration::from_millis(20).min(deadline.saturating_duration_since(Instant::now())));
        }
    }

    fn recycle(mut self) {
        let ready = self.slot.kernel().unwrap();
        if ready.retired.load(Ordering::Acquire) { return; }
        self.kernel.as_mut().unwrap().last_used = Instant::now();
        let mut idle = ready.idle.lock().unwrap_or_else(|e| e.into_inner());
        debug_assert!(idle.is_none());
        *idle = self.kernel.take();
    }
}

impl Drop for RunningKernel<'_> {
    fn drop(&mut self) {
        if self.kernel.is_some() { detach_slot(self.session, self.slot); }
    }
}

/// The agent's own transport identity, for the steps it runs.
struct Caller {
    token: String,
    runtime: crate::role_revision::RuntimeAgentId,
    fence: crate::agent_bus::mcp::CallerFence,
}

fn caller(request: &SimpleHttpRequest, agent: &auth::AgentContext) -> Result<Caller> {
    let denied = || RelayError::new("permission_denied");
    let token = request.headers.get("authorization").and_then(|v| v.strip_prefix("Bearer ")).ok_or_else(denied)?;
    Ok(Caller {
        token: token.to_string(),
        runtime: crate::role_revision::RuntimeAgentId::new(agent.runtime.clone()).map_err(|_| denied())?,
        fence: crate::agent_bus::mcp::CallerFence { thread_id: agent.thread.clone(), generation: agent.generation },
    })
}

/// `POST /v2/browser/scripts` (cxa1): run one script call, or reset.
pub fn submit(request: &SimpleHttpRequest, context: ManagementRequestContext) -> Result<super::agent_api::Reply> {
    let agent = auth::agent(request, context, false)?;
    if crate::agent_bus::tool_policy::browser_surface(&agent.session) != Some(crate::agent_bus::mcp_browser::Surface::Script) {
        return Err(RelayError::new("browser_disabled"));
    }
    let input: ScriptRequest = parse(&request.body)?;
    let reset_only = input.reset == Some(true);
    let valid = identifier(&input.request_id)
        && if reset_only { input.code.is_none() && input.title.is_none() } else {
            input.reset.is_none()
                && input.title.as_deref().is_some_and(|t| !t.trim().is_empty() && t.chars().count() <= 200 && !t.chars().any(char::is_control))
                && input.code.as_deref().is_some_and(|c| !c.trim().is_empty() && c.len() <= MAX_CODE_BYTES)
        };
    if !valid {
        return Err(RelayError::new("invalid_request"));
    }
    if !reset_only && !identifier(&agent.turn) {
        return Err(RelayError::new("permission_denied"));
    }
    // Live check: the owner may have switched the agent out of full access.
    if !super::owner::agent(context, &agent.session)?.full_access {
        return Err(RelayError::new("permission_denied"));
    }
    submit_once(super::agent_api::repository()?, &agent, &input, || {
        let caller = caller(request, &agent)?;
        // Every step still belongs to this turn and rechecks its pause gate.
        run_with_transport(&agent.session, &input.request_id, input.title.as_deref().unwrap_or_default(), input.code.as_deref().unwrap_or_default(),
            SCRIPT_BUDGET, files::TRANSFER_TIMEOUT, &mut |step, tool, args, transfer_until| match step_gate(context, &agent.session, &agent.turn) {
                Some(code) => refusal(code),
                None => crate::agent_bus::mcp_browser::send_wire(&caller.token, &caller.runtime, &caller.fence, step, tool, args, transfer_until),
            })
    })
}

// Arbitrary JavaScript can change kernel state even with zero browser steps.
// Keep the existing durable replay key for both execution and reset.
fn submit_once(
    repo: &RequestIdempotencyRepository,
    agent: &auth::AgentContext,
    input: &ScriptRequest,
    start: impl FnOnce() -> Result<RunResult>,
) -> Result<super::agent_api::Reply> {
    let reset_only = input.reset == Some(true);
    let scope = format!("{}script", super::agent_api::prefix(agent));
    let canonical = json!({"tool":"browser_script","title":input.title,"codeSha256":input.code.as_deref().map(|c| format!("{:x}", Sha256::digest(c.as_bytes()))),"reset":reset_only});
    let claim = match repo.begin_browser_script(&scope, &input.request_id, &canonical, &agent.session)
        .map_err(|_| RelayError::new("browser_unavailable"))? {
        BeginRequest::Forward(claim) => claim,
        // A retransmit never runs the script again.
        BeginRequest::Completed(response) => return Ok(super::agent_api::Reply::text(json!({
            "requestId": input.request_id, "status": response.body["status"], "resultRetained": false,
            "note": "This script call already ran; its output is not kept. Observe the page before doing anything else."}))),
        BeginRequest::InProgress => return Err(RelayError::new("script_running")),
        BeginRequest::Conflict => return Err(RelayError::new("request_conflict")),
        BeginRequest::OutcomeUnknown => return Err(RelayError::new("outcome_unknown")),
        BeginRequest::CapacityExceeded(full) => return Ok(super::agent_api::Reply::capacity(full)),
    };
    let settle = |status: &str, failed: bool| {
        let _ = repo.complete(&claim, if failed { 400 } else { 200 }, "Browser script result", json!({"status": status}));
    };
    if reset_only {
        let epoch = reset(&agent.session);
        settle("succeeded", false);
        return Ok(super::agent_api::Reply::text(json!({"reset": true, "previousEpoch": epoch,
            "note": "Kernel variables are gone. Pages, tabs and leases are unchanged; nothing was undone."})));
    }
    match start() {
        Ok(result) => {
            if result.outcome_unknown {
                // Completed rows may be evicted under pressure. Never let
                // replay re-run earlier steps around an uncertain write.
                let _ = repo.mark_outcome_unknown(&claim);
            } else {
                settle(if result.failed { "failed" } else { "succeeded" }, result.failed);
            }
            Ok(super::agent_api::Reply::mcp(result.content))
        }
        Err(error) => {
            // Only caller validation or pre-write kernel acquisition failed.
            // Once a run might have reached Node, even a lost kernel returns
            // a failed RunResult and keeps the durable replay guard above.
            if matches!(error.code, "permission_denied" | "script_runtime_unavailable" | "busy" | "browser_unavailable") {
                repo.release_browser_refusal(&claim).map_err(|_| RelayError::new("browser_unavailable"))?;
            } else {
                let _ = repo.mark_outcome_unknown(&claim);
            }
            Err(error)
        }
    }
}

/// Why the next step must not be sent, if any.
fn step_gate(context: ManagementRequestContext, session: &str, turn: &str) -> Option<&'static str> {
    let current = (context.load_runtime_status)(session).ok().flatten().and_then(|status| status.active_turn_id);
    if current.as_deref() != Some(turn) {
        return Some("turn_ended");
    }
    match crate::asks::store::AskStore::open_default() {
        Ok(store) => pause_refusal(&store, session),
        Err(_) => Some("pause_state_unavailable"),
    }
}

/// How long a step waits while the host authority fence is held (another
/// agent's start or stop, an owner input's admission) before giving up.
const FENCE_WAIT: Duration = Duration::from_secs(5);

/// Only a recorded pause (the agent's own or its project's) is agent_paused.
/// A busy authority fence decides nothing: wait for it without blocking on it,
/// then say the host was busy. An unreadable pause state holds the step too,
/// under its own code; neither claims the owner paused the agent.
fn pause_refusal(store: &crate::asks::store::AskStore, session: &str) -> Option<&'static str> {
    pause_refusal_with(FENCE_WAIT, || crate::asks::pause_admission::gate(store, session))
}
fn pause_refusal_with(wait: Duration, mut gate: impl FnMut() -> anyhow::Result<crate::asks::pause_admission::Gate>) -> Option<&'static str> {
    use crate::asks::pause_admission::Gate;
    let deadline = Instant::now() + wait;
    loop {
        match gate() {
            Ok(Gate::Open) => return None,
            Ok(Gate::Paused) => return Some("agent_paused"),
            Ok(Gate::Deferred) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(50)),
            Ok(Gate::Deferred) => return Some("host_busy"),
            Err(_) => return Some("pause_state_unavailable"),
        }
    }
}

fn refusal(code: &str) -> Value {
    let message = match code {
        "turn_ended" => "This turn has ended; no step was sent. Browser steps run only in the turn that started the script.",
        "host_busy" => "The host was busy for a few seconds (another agent starting or stopping, or an owner action); no step was sent. Send this step again.",
        "pause_state_unavailable" => "The host could not read whether this agent is paused; no step was sent. Try again shortly; tell the owner if it keeps happening.",
        _ => "The owner paused this agent; no step was sent. End this call; work continues when the owner resumes.",
    };
    json!({"isError": true, "content": [{"type": "text", "text": json!({"error": {"code": code, "message": message}}).to_string()}]})
}

pub struct RunResult {
    pub content: Value,
    pub failed: bool,
    // Independent of JS success: a script may catch an uncertain write.
    outcome_unknown: bool,
}

/// Run `code` in `session`'s kernel. `send` performs one wire command (as
/// the agent). Err means the run was never sent. After the first write attempt
/// all failures must return Ok with a failed RunResult to prevent replay.
pub fn run(session: &str, request: &str, title: &str, code: &str, send: &mut dyn FnMut(&str, &str, &Value) -> Value) -> Result<RunResult> {
    run_with_budget(session, request, title, code, SCRIPT_BUDGET, send)
}

fn run_with_budget(session: &str, request: &str, title: &str, code: &str, budget: Duration,
    send: &mut dyn FnMut(&str, &str, &Value) -> Value) -> Result<RunResult> {
    run_with_transport(session, request, title, code, budget, files::TRANSFER_TIMEOUT,
        &mut |id, tool, args, _| send(id, tool, args))
}

fn run_with_transport(session: &str, request: &str, title: &str, code: &str, budget: Duration,
    mut file_credit: Duration, send: &mut dyn FnMut(&str, &str, &Value, Option<Instant>) -> Value) -> Result<RunResult> {
    let slot = kernel_for(session)?;
    let mut deadline = Instant::now() + budget;
    let hard_deadline = deadline + file_credit;
    let mut running = RunningKernel::acquire(session, &slot, deadline)?;
    let kernel = running.kernel.as_mut().unwrap();
    let fresh = kernel.runs == 0;
    kernel.runs += 1;
    *slot.turn_ended.lock().unwrap_or_else(|e| e.into_inner()) = None;
    let run_id = kernel.runs;
    let epoch = kernel.epoch;
    let started = json!({"t":"run","run":run_id,"title":title,"code":code,"syncBudgetMs":deadline.saturating_duration_since(Instant::now()).as_millis() as u64});
    let mut steps: Vec<Value> = Vec::new();
    let mut images: Vec<Value> = Vec::new();
    // Inspect the trusted wire reply before visit/snapshot aggregation,
    // script catch handlers and output truncation can hide a failed write.
    // Page text and user-constructed BrowserErrors are never evidence.
    let mut outcome_unknown = false;
    let outcome = (|| -> std::result::Result<Value, &'static str> {
        writeln!(kernel.stdin, "{started}").and_then(|_| kernel.stdin.flush()).map_err(|_| "kernel_lost")?;
        loop {
            let left = deadline.checked_duration_since(Instant::now()).ok_or("script_timeout")?;
            let line = match checked_operation!(ThreadWait, kernel.lines.recv_timeout(left)) {
                Ok(line) => line,
                Err(mpsc::RecvTimeoutError::Timeout) => return Err("script_timeout"),
                Err(mpsc::RecvTimeoutError::Disconnected) => return Err("kernel_lost"),
            };
            let Ok(message) = serde_json::from_str::<Value>(&line) else { continue; };
            if message["run"] != json!(run_id) { continue; }
            match message["t"].as_str() {
                Some("call") => {
                    let step_deadline = deadline;
                    let mut credited = Duration::ZERO;
                    let mut reply = step(request, &message, &mut steps, &mut images, step_deadline, &mut |id, tool, args| {
                        let started = Instant::now();
                        let transfer_until = (tool == files::TOOL && files::transfers_files(args))
                            .then_some(hard_deadline - files::TRANSFER_REPLY_MARGIN);
                        let reply = send(id, tool, args, transfer_until);
                        if transfer_until.is_some() {
                            credited = started.elapsed().min(file_credit);
                            file_credit -= credited;
                            deadline += credited;
                        }
                        if reply["isError"] == true && tool != "browser_status_lookup"
                            && !super::agent_api::read_only_wire(tool, args)
                            && reply.pointer("/content/0/text").and_then(Value::as_str)
                                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                                .is_some_and(|body| body["error"]["code"] == "outcome_unknown")
                        {
                            outcome_unknown = true;
                        }
                        reply
                    });
                    if !credited.is_zero() {
                        reply["fileTransferTimeMs"] = json!(credited.as_millis() as u64);
                    }
                    // A page can survive in state or globalThis between calls.
                    // Track its presence for the lifetime of this process.
                    if steps.last().is_some_and(|step| step["command"] == "read" && step.get("kind").is_some()) {
                        kernel.has_read_content = true;
                    }
                    writeln!(kernel.stdin, "{reply}").and_then(|_| kernel.stdin.flush()).map_err(|_| "kernel_lost")?;
                }
                Some("done") => return Ok(message),
                _ => {}
            }
        }
    })();
    let read_content = kernel.has_read_content;
    let kernel_view = json!({"epoch": epoch, "fresh": fresh});
    let done = match outcome {
        Ok(done) => {
            running.recycle();
            done
        }
        Err(code) => {
            // A script past its budget (or a dead kernel) loses the kernel:
            // its variables are gone; steps already sent keep their own state.
            drop(running);
            let body = json!({"ok": false, "error": {"code": code, "message": if code == "script_timeout" {
                "The script ran past its time budget; the kernel was stopped and its variables are gone. Use browser.status(requestId) with the IDs in steps, then check the page or business state. Do not automatically run the script again."
            } else { "The script kernel stopped; its variables are gone." }}, "steps": steps, "kernel": kernel_view});
            return Ok(RunResult { content: text_content(&body), failed: true, outcome_unknown: true });
        }
    };
    let ok = done["ok"] == true;
    let mut text = String::new();
    let mut emitted_image: Option<Value> = None;
    let mut notes = Vec::new();
    for item in done["output"].as_array().into_iter().flatten() {
        match item["type"].as_str() {
            Some("text") => {
                if !text.is_empty() && !text.ends_with('\n') { text.push('\n'); }
                text.push_str(item["text"].as_str().unwrap_or_default());
            }
            Some("image") => {
                let found = item["handle"].as_str().and_then(|h| images.iter().find(|i| i["handle"] == h));
                match (found, &emitted_image) {
                    (Some(image), None) => emitted_image = Some(image["block"].clone()),
                    (Some(_), Some(_)) => notes.push("only the first emitted image is returned; emit others in later calls"),
                    (None, _) => notes.push("emitImage needs a screenshot result from this call"),
                }
            }
            _ => {}
        }
    }
    let mut body = json!({"ok": ok, "output": text, "steps": steps, "kernel": kernel_view});
    if done["truncated"] == true { body["truncated"] = json!(true); }
    if !ok { body["error"] = done["error"].clone(); }
    if !notes.is_empty() { body["notes"] = json!(notes); }
    let mut content = text_content(&body);
    // Keep the text envelope inside the façade's text budget.
    if read_content && done["truncated"] == true
        || serde_json::to_vec(&content).map_or(0, |v| v.len()) > crate::agent_bus::mcp_browser::MAX_TEXT_BYTES - 512 {
        // Script output is opaque. Never pair a clipped content page with a
        // cursor that skips the omitted text. Keep receipts and step errors.
        body["output"] = if read_content {
            json!("Content output exceeded the script budget. Return a smaller excerpt or request fewer characters per page.")
        } else { json!(cut(&text, 32 * 1024)) };
        body["truncated"] = json!(true);
        if serde_json::to_vec(&body).map_or(0, |v| v.len()) > 48 * 1024 { body["steps"] = json!(steps.len()); }
        content = text_content(&body);
        if serde_json::to_vec(&content).map_or(0, |v| v.len()) > crate::agent_bus::mcp_browser::MAX_TEXT_BYTES - 512 {
            if let Some(value) = body.pointer_mut("/error/details/evidence") {
                super::evidence::omit_values(value);
            }
            if let Some(batch) = body.pointer_mut("/error/steps").and_then(Value::as_array_mut) {
                for step in batch.iter_mut().filter_map(Value::as_object_mut) {
                    step.remove("value");
                    if let Some(value) = step.get_mut("evidence") {
                        super::evidence::omit_values(value);
                    }
                }
            }
            if !read_content { body["output"] = json!(cut(&text, 8 * 1024)); }
            content = text_content(&body);
        }
    }
    if let Some(image) = emitted_image {
        content["content"].as_array_mut().unwrap().push(image);
    }
    Ok(RunResult { content, failed: !ok, outcome_unknown })
}

fn cut(text: &str, max: usize) -> &str {
    if text.len() <= max { return text; }
    let mut end = max;
    while !text.is_char_boundary(end) { end -= 1; }
    &text[..end]
}

fn text_content(body: &Value) -> Value {
    json!({"content":[{"type":"text","text":body.to_string()}]})
}

/// One kernel step → one `browser` command under a derived request id.
fn step(request: &str, message: &Value, steps: &mut Vec<Value>, images: &mut Vec<Value>, deadline: Instant,
    send: &mut dyn FnMut(&str, &str, &Value) -> Value) -> Value {
    let (run, seq) = (message["run"].clone(), message["seq"].clone());
    let reply_error = |error: Value| json!({"t":"reply","run":run,"seq":seq,"error":error});
    let command = message["command"].as_str().unwrap_or_default().to_string();
    if steps.len() >= MAX_STEPS {
        return reply_error(json!({"code":"step_limit","message":"This script call reached its step limit; continue in another call."}));
    }
    if Instant::now() >= deadline {
        return reply_error(json!({"code":"script_timeout","message":"The script's time budget is used up; no step was sent."}));
    }
    let ordinal = steps.len() + 1;
    let step_id = crate::agent_bus::mcp_browser::step_request(request, &format!("script-step-{ordinal}"));
    let mut args = json!({"command": command, "args": message["args"].clone()});
    let locator = command == "find" && args.pointer("/args/query/locator").is_some();
    if locator && args["args"]["query"].get("state").is_some() && args["args"]["query"].get("timeoutMs").is_none() {
        args["args"]["query"]["timeoutMs"] = json!(8000);
    }
    if let Some(timeout) = args["args"]["query"]["timeoutMs"].as_u64().filter(|ms| locator && (1..=8000).contains(ms)) {
        let remaining = deadline.saturating_duration_since(Instant::now()).as_millis() as u64;
        if remaining == 0 { return reply_error(json!({"code":"script_timeout"})); }
        args["args"]["query"]["timeoutMs"] = json!(timeout.min(remaining));
    }
    let result = crate::agent_bus::mcp_browser::invoke_with(&step_id, crate::agent_bus::mcp_browser::COMMAND, &args, |r, t, a| send(r, t, a));
    let failed = result["isError"] == true;
    let mut parsed = Vec::new();
    let mut image = None;
    for block in result["content"].as_array().into_iter().flatten() {
        match block["type"].as_str() {
            Some("text") => {
                let text = block["text"].as_str().unwrap_or_default();
                parsed.push(serde_json::from_str::<Value>(text).unwrap_or_else(|_| json!(text)));
            }
            Some("image") => {
                let handle = format!("img-{}", images.len() + 1);
                images.push(json!({"handle": handle, "block": block}));
                image = Some(json!({"image": handle, "mimeType": block["mimeType"]}));
            }
            _ => {}
        }
    }
    // Only a returned wire receipt gets the actual triggering write ID. A
    // status lookup uses the original ID, never the read's own step ID.
    let mut applied = None;
    if let (false, [body]) = (failed, parsed.as_mut_slice()) {
        let args = &message["args"];
        let slot = if command == "status" {
            args["requestId"].as_str().map(|id| (body, id))
        } else if command == "act" && super::click_dialog::bound_click(args).is_some() {
            if let Some(actions) = args["actions"].as_array() {
                body["steps"].as_array_mut().filter(|steps| steps.len() == actions.len())
                    .and_then(|steps| steps.last_mut()).map(|step| (step, step_id.as_str()))
            } else {
                Some((body, step_id.as_str()))
            }
        } else {
            None
        };
        if let Some((dialog, id)) = slot.and_then(|(s, id)| s.get_mut("dialog").map(|d| (d, id))) {
            dialog["triggerRequestId"] = json!(id);
            if command == "act" { applied = dialog["responseApplied"].as_bool(); }
        }
    }
    // A first-page visit failure wraps the wire error in its page report.
    let error = parsed.first().and_then(|v| v.get("error").or_else(|| {
        (command == "visit" && failed).then(|| v.pointer("/pages/0/error/error")).flatten()
    }));
    let error_code = error.and_then(|v| v["code"].as_str()).map(str::to_string);
    let mut record = json!({"step": ordinal, "command": command, "ok": !failed});
    if let Some(id) = error.and_then(|v| v["requestId"].as_str()) {
        record["requestId"] = json!(id);
    } else if !failed && !matches!(command.as_str(), "docs" | "status" | "list" | "identities" | "read" | "find" | "screenshot")
        && !(command == "files" && message["args"]["mode"] == "downloads")
        && !(command == "act" && (message["args"]["action"]["kind"] == "wait" || super::commands::only_waits(&message["args"]["actions"]))) {
        record["requestId"] = json!(step_id);
    }
    if locator {
        record["kind"] = json!("locator");
        // The association stays in the kernel protocol, never in tab.find.
        let write = message["expectOf"].as_u64().and_then(|n| n.checked_sub(1))
            .and_then(|i| steps.get_mut(i as usize))
            .filter(|w| w["command"] == "act" && w["ok"] == true && w.get("requestId").is_some());
        if !failed && args["args"]["query"]["state"] == "visible" {
            if let (Some(write), Some(evidence)) = (write, parsed.first().and_then(|v| v.get("match"))) {
                // Keep page text and blocker names in the explicit script
                // result only. The step summary records fixed match fields.
                let summary = ["count", "matched", "elapsedMs", "reason", "visible", "enabled"]
                    .into_iter()
                    .filter_map(|key| evidence.get(key).map(|value| (key.to_owned(), value.clone())))
                    .collect();
                write["expect"] = Value::Object(summary);
            }
        }
    }
    // Keep headings, refs, cursors and page text out of the step summary.
    if command == "read" && !failed {
        if let Some(format) = message.pointer("/args/content/format").and_then(Value::as_str) {
            record["kind"] = json!(format);
        }
    }
    // The owner's timeline names act steps by kind (never their values).
    if let Some(kind) = message.pointer("/args/action/kind").and_then(Value::as_str)
        .filter(|kind| command == "act" && (1..=32).contains(&kind.len()) && kind.chars().all(|c| c.is_ascii_alphabetic())) {
        record["kind"] = json!(kind);
    }
    if let Some(applied) = applied {
        record["dialog"] = json!({"responseApplied":applied});
    }
    if command == "files" && matches!(message["args"]["mode"].as_str(), Some("set" | "downloads" | "cancelDownload")) {
        record["kind"] = message["args"]["mode"].clone();
    }
    if let Some(code) = &error_code {
        record["error"] = json!(code);
    }
    let first = parsed.first().unwrap_or(&Value::Null);
    if command == "act" {
        if let Some(flags) = first.get("evidence").or_else(|| first.pointer("/error/details/evidence"))
            .and_then(super::evidence::flags) {
            record["evidence"] = flags;
        }
        if let Some(steps) = first.get("steps").and_then(super::evidence::step_flags) {
            record["steps"] = steps;
        }
    }
    steps.push(record);
    if failed {
        let mut error = error.cloned().unwrap_or_else(|| json!({"code":"browser_unavailable"}));
        if first["kind"] == "tab.actBatch" {
            if let Some(steps) = first.get("steps") {
                error["steps"] = steps.clone();
            }
        }
        return reply_error(error);
    }
    if command == "list" && message["capabilities"] == true {
        let result = super::script_capabilities::advertised(super::relay());
        return json!({"t":"reply","run":run,"seq":seq,"result":result});
    }
    let value = match (parsed.len(), image) {
        (_, Some(image)) => image,
        (1, None) => parsed.remove(0),
        _ => json!(parsed),
    };
    json!({"t":"reply","run":run,"seq":seq,"result":value})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stalled_startup_does_not_block_other_sessions_or_turn_bookkeeping() {
        let session = format!("startup-stalled-{}", uuid::Uuid::new_v4());
        let (began, ready) = mpsc::sync_channel(1);
        let (release, released) = mpsc::sync_channel(1);
        let slow_session = session.clone();
        let slow = std::thread::spawn(move || kernel_for_with(&slow_session, |_| {
            began.send(()).unwrap();
            let _ = released.recv_timeout(Duration::from_secs(5));
            Err(RelayError::new("script_runtime_unavailable"))
        }).err().unwrap().code);
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        let (done, completed) = mpsc::sync_channel(1);
        let fast_session = session.clone();
        let fast = std::thread::spawn(move || {
            turn_completed(&fast_session);
            let other = format!("startup-other-{}", uuid::Uuid::new_v4());
            assert_eq!(kernel_for_with(&other, |_| Err(RelayError::new("script_runtime_unavailable"))).err().unwrap().code, "script_runtime_unavailable");
            reset(&other);
            done.send(()).unwrap();
        });
        let result = completed.recv_timeout(Duration::from_secs(1));
        release.send(()).unwrap();
        assert_eq!(slow.join().unwrap(), "script_runtime_unavailable");
        fast.join().unwrap();
        assert!(result.is_ok(), "startup held the global kernel registry");
        assert!(!registry().lock().unwrap().kernels.contains_key(&session));
    }

    #[cfg(unix)]
    fn fake_kernel(epoch: u64) -> Result<Kernel> {
        let mut child = Command::new("/bin/sh").args(["-c", "exec cat"]).stdin(Stdio::piped()).stdout(Stdio::null()).spawn().unwrap();
        let stdin = child.stdin.take().unwrap();
        let (_sender, lines) = mpsc::channel();
        Ok(Kernel { child, stdin, lines, epoch, runs: 0, has_read_content: false, last_used: Instant::now() })
    }

    #[cfg(unix)]
    #[test]
    fn simultaneous_same_session_callers_share_one_startup() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let session = format!("startup-shared-{}", uuid::Uuid::new_v4());
        let starts = Arc::new(AtomicUsize::new(0));
        let (began, ready) = mpsc::sync_channel(1);
        let (release, released) = mpsc::sync_channel(1);
        let (first_session, first_starts) = (session.clone(), starts.clone());
        let first = std::thread::spawn(move || kernel_for_with(&first_session, |epoch| {
            first_starts.fetch_add(1, Ordering::SeqCst);
            began.send(()).unwrap();
            let _ = released.recv_timeout(Duration::from_secs(5));
            fake_kernel(epoch)
        }));
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        let (second_session, second_starts) = (session.clone(), starts.clone());
        let second = std::thread::spawn(move || kernel_for_with(&second_session, |epoch| {
            second_starts.fetch_add(1, Ordering::SeqCst);
            fake_kernel(epoch)
        }));
        let deadline = Instant::now() + Duration::from_secs(2);
        while Arc::strong_count(registry().lock().unwrap().kernels.get(&session).unwrap()) < 3 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        release.send(()).unwrap();
        let a = first.join().unwrap().unwrap();
        let b = second.join().unwrap().unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        reset(&session);
        drop((a, b));
    }

    #[cfg(unix)]
    #[test]
    fn reset_during_startup_cannot_replace_a_new_epoch() {
        let session = format!("startup-reset-{}", uuid::Uuid::new_v4());
        let (began, ready) = mpsc::sync_channel(1);
        let (release, released) = mpsc::sync_channel(1);
        let slow_session = session.clone();
        let slow = std::thread::spawn(move || kernel_for_with(&slow_session, |epoch| {
            began.send(()).unwrap();
            let _ = released.recv_timeout(Duration::from_secs(5));
            fake_kernel(epoch)
        }).err().unwrap().code);
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(reset(&session), 1);
        let new_slot = kernel_for_with(&session, fake_kernel).unwrap();
        assert_eq!(new_slot.kernel().unwrap().idle.lock().unwrap().as_ref().unwrap().epoch, 2);
        release.send(()).unwrap();
        assert_eq!(slow.join().unwrap(), "busy");
        assert!(Arc::ptr_eq(registry().lock().unwrap().kernels.get(&session).unwrap(), &new_slot));
        reset(&session);
        drop(new_slot);
    }

    include!("locator_script_tests.rs");

    struct KernelDir(PathBuf);
    impl Drop for KernelDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn node_fixture() -> Option<(impl Drop, KernelDir)> {
        // Resolve the installed Node first. Then keep the kernel file out of
        // other tests' temporary HOME trees for the lifetime of this test.
        if node().is_none() {
            eprintln!("no supported Node (CUTEX_BROWSER_SCRIPT_NODE / DSH / Kimi): kernel tests skipped");
            return None;
        }
        let root = std::env::temp_dir().join(format!("browser-kernel-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let instance = crate::config::instance::scoped_test_selection(
            crate::config::instance::Selection::Custom(root.clone()),
        );
        Some((instance, KernelDir(root)))
    }

    fn body(result: &RunResult) -> Value {
        serde_json::from_str(result.content["content"][0]["text"].as_str().unwrap()).unwrap()
    }

    #[test]
    fn blocked_step_releases_mutex_but_keeps_exclusive_kernel_and_wait_budget() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("script-blocked-{}", uuid::Uuid::new_v4());
        let (entered, ready) = mpsc::sync_channel(1);
        let (release, released) = mpsc::sync_channel(1);
        let runner = session.clone();
        let instance = crate::config::instance::selected().unwrap();
        let first = std::thread::spawn(move || {
            let _instance = crate::config::instance::scoped_test_selection(instance);
            run(&runner, "first", "Run", "state.n = 1; await browser.list(); state.n++", &mut |_, tool, _| {
                assert_eq!(tool, "browser_list");
                entered.send(()).unwrap();
                released.recv_timeout(Duration::from_secs(10)).unwrap();
                text_content(&json!([]))
            }).unwrap()
        });
        ready.recv_timeout(Duration::from_secs(15)).unwrap();
        let slot = kernel_for(&session).unwrap();
        assert!(slot.kernel().unwrap().idle.try_lock().expect("mutex held across step").is_none());
        drop(slot);
        turn_completed(&session);
        reap(Instant::now() + IDLE_AFTER_TURN + Duration::from_secs(1));
        let start = Instant::now();
        let budget = Duration::from_millis(80);
        let busy = run_with_budget(&session, "busy", "Run", "state.n = 99; await browser.list()", budget,
            &mut |_, _, _| panic!("busy script reached the wire"));
        assert_eq!(busy.err().unwrap().code, "busy");
        assert!(start.elapsed() >= budget && start.elapsed() < Duration::from_secs(2));
        let waiter = session.clone();
        let instance = crate::config::instance::selected().unwrap();
        let next = std::thread::spawn(move || {
            let _instance = crate::config::instance::scoped_test_selection(instance);
            run(&waiter, "next", "Run", "return state.n",
                &mut |_, _, _| panic!("unexpected step")).unwrap()
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        while Arc::strong_count(registry().lock().unwrap().kernels.get(&session).unwrap()) < 3 {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        release.send(()).unwrap();
        let first = body(&first.join().unwrap());
        let next = body(&next.join().unwrap());
        assert_eq!(first["ok"], true, "{first}");
        assert_eq!(first["kernel"], json!({"fresh":true,"epoch":1}));
        assert_eq!(next["kernel"], json!({"fresh":false,"epoch":1}));
        assert_eq!(next["output"], "2", "{next}");
        reset(&session);
    }

    #[test]
    fn reset_rejects_old_waiters_and_failed_owner_cannot_detach_replacement() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("script-reset-{}", uuid::Uuid::new_v4());
        let old = kernel_for(&session).unwrap();
        let running = RunningKernel::acquire(&session, &old, Instant::now() + SCRIPT_BUDGET).unwrap();
        assert_eq!(reset(&session), 1);
        let new = kernel_for(&session).unwrap();
        assert_eq!(new.epoch, 2);
        drop(running);
        assert_eq!(RunningKernel::acquire(&session, &old, Instant::now() + SCRIPT_BUDGET).err().unwrap().code, "busy");
        assert!(Arc::ptr_eq(&kernel_for(&session).unwrap(), &new));
        let running = RunningKernel::acquire(&session, &new, Instant::now() + SCRIPT_BUDGET).unwrap();
        assert_eq!(reset(&session), 2);
        running.recycle();
        assert_eq!(RunningKernel::acquire(&session, &new, Instant::now() + SCRIPT_BUDGET).err().unwrap().code, "busy");
        assert!(!registry().lock().unwrap().kernels.contains_key(&session));
    }

    #[test]
    fn unwinding_step_discards_kernel_and_next_script_starts_fresh() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("script-unwind-{}", uuid::Uuid::new_v4());
        let result = std::panic::catch_unwind(|| {
            run(&session, "panic", "Run", "state.n = 42; await browser.list()", &mut |_, _, _| panic!("step interrupted"))
        });
        assert!(result.is_err());
        assert!(!registry().lock().unwrap().kernels.contains_key(&session));
        let next = run(&session, "after", "Run", "return typeof state.n", &mut |_, _, _| panic!("unexpected step")).unwrap();
        assert_eq!(body(&next)["kernel"], json!({"fresh":true,"epoch":2}));
        assert_eq!(body(&next)["output"], "undefined");
        reset(&session);
    }

    /// Another agent's start or an owner admission holding the host authority
    /// fence is not a pause: the step is not refused as agent_paused.
    #[test]
    fn a_busy_authority_fence_is_not_reported_as_an_owner_pause() {
        use crate::config::instance::{scoped_test_selection, Selection};
        // The ask database alone does not isolate this gate. Migration and
        // roster lookups use the selected instance, which is thread-local.
        let (store, dir) = {
            let _guard = crate::config::paths::test_home_env_lock();
            crate::asks::store::tests::temp_store("script-step-fence")
        };
        let home = dir.join("instance");
        std::fs::create_dir_all(&home).unwrap();
        let instance = Selection::Custom(home.canonicalize().unwrap());
        let selection = scoped_test_selection(instance.clone());
        store.with_state(|_| ()).unwrap();
        let session = "cutex.script-fence";
        assert_eq!(pause_refusal(&store, session), None);
        let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
        let fence = roster.lock_mutations().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let held = crate::asks::store::AskStore::at(&dir);
        let worker_instance = instance.clone();
        let worker = std::thread::spawn(move || {
            let _selection = scoped_test_selection(worker_instance);
            tx.send(pause_refusal(&held, session)).unwrap();
        });
        let refused = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        worker.join().unwrap();
        assert_ne!(refused, Some("agent_paused"), "a busy fence must not read as the owner's pause");
        // Released within the step's wait: the step goes ahead.
        let (tx, rx) = std::sync::mpsc::channel();
        let held = crate::asks::store::AskStore::at(&dir);
        let worker_instance = instance.clone();
        let worker = std::thread::spawn(move || {
            let _selection = scoped_test_selection(worker_instance);
            tx.send(pause_refusal(&held, session)).unwrap();
        });
        std::thread::sleep(Duration::from_millis(300));
        drop(fence);
        assert_eq!(rx.recv_timeout(Duration::from_secs(10)).unwrap(), None);
        worker.join().unwrap();
        // The owner's real pause still refuses the step as agent_paused.
        let _ = store.with_state(|s| crate::asks::agent_pause::pause(s, session, "owner", None, chrono::Utc::now())).unwrap();
        assert_eq!(pause_refusal(&store, session), Some("agent_paused"));
        drop(selection);
        let _ = std::fs::remove_dir_all(dir);
    }
    /// The step's decision over the pause gate: wait out a busy fence, then
    /// say the host was busy; an unreadable state is its own code.
    #[test]
    fn step_gate_waits_out_a_busy_fence_and_names_each_refusal() {
        use crate::asks::pause_admission::Gate;
        let mut answers = vec![Gate::Deferred, Gate::Deferred, Gate::Open].into_iter();
        assert_eq!(pause_refusal_with(Duration::from_secs(5), || Ok(answers.next().unwrap())), None);
        let started = Instant::now();
        assert_eq!(pause_refusal_with(Duration::from_millis(200), || Ok(Gate::Deferred)), Some("host_busy"));
        assert!(started.elapsed() >= Duration::from_millis(200));
        assert_eq!(pause_refusal_with(Duration::from_secs(5), || Ok(Gate::Paused)), Some("agent_paused"));
        assert_eq!(pause_refusal_with(Duration::from_secs(5), || anyhow::bail!("store")), Some("pause_state_unavailable"));
        for code in ["host_busy", "pause_state_unavailable"] {
            assert!(!refusal(code).to_string().contains("owner paused"), "{code}");
        }
        assert!(refusal("host_busy").to_string().contains("Send this step again"));
    }
    /// The kernel keeps state between calls; every step is one `browser`
    /// command with its own derived request id; failures carry it; images
    /// are returned only when emitted; reset forgets variables.
    #[test]
    fn paused_or_ended_turn_refuses_each_step_without_a_request_id() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("cutex.script-{}", uuid::Uuid::new_v4());
        let mut sent = 0;
        let mut gate = |_: &str, _: &str, _: &Value| -> Value { sent += 1; refusal(if sent == 1 { "agent_paused" } else { "turn_ended" }) };
        let result = run(&session, "browser-outer-p", "Pay", r#"
            const seen = [];
            for (const url of ["https://example.com/a", "https://example.com/b"]) {
              try { await browser.open(url); } catch (e) { seen.push([e.code, e.requestId ?? null]); }
            }
            return seen;"#, &mut gate).unwrap();
        let b = body(&result);
        assert_eq!(b["ok"], true, "{b}");
        let output: Value = serde_json::from_str(b["output"].as_str().unwrap()).unwrap();
        assert_eq!(output, json!([["agent_paused", null], ["turn_ended", null]]));
        assert!(b["steps"].as_array().unwrap().iter().all(|step| step.get("requestId").is_none()), "{b}");
        reset(&session);
    }
    #[test]
    fn script_kernel_runs_steps_through_the_browser_command_and_keeps_state() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("cutex.script-{}", uuid::Uuid::new_v4());
        let png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jvN8AAAAASUVORK5CYII=";
        let calls = std::cell::RefCell::new(Vec::new());
        let mut wire = |request: &str, tool: &str, args: &Value| -> Value {
            calls.borrow_mut().push((request.to_string(), tool.to_string(), args.clone()));
            let text = |v: Value| json!({"content":[{"type":"text","text":v.to_string()}]});
            match tool {
                "browser_open" => text(json!({"kind":"tabs.open","tab":{"guestId":"g1","url":args["url"],"title":"T","pageGeneration":1}})),
                "browser_read" => text(json!({"kind":"tab.snapshot","nodes":[{"ref":"r1"},{"ref":"r2"}]})),
                "browser_screenshot" => json!({"content":[{"type":"image","mimeType":"image/png","data":png}]}),
                _ => crate::agent_bus::mcp_browser::tag_request(crate::agent_bus::mcp_browser::failure("outcome_unknown"), request),
            }
        };
        let first = run(&session, "browser-outer-1", "Shop", r#"
            state.count = (state.count ?? 0) + 1;
            const tab = await browser.open("https://example.com/");
            const page = await tab.read();
            globalThis.guest = tab.guestId;
            return { count: state.count, refs: page.nodes.length };"#, &mut wire).unwrap();
        let b = body(&first);
        assert_eq!(b["ok"], true, "{b}");
        assert_eq!(b["kernel"]["fresh"], true);
        assert!(b["output"].as_str().unwrap().contains("\"refs\": 2"));
        assert_eq!(b["steps"].as_array().unwrap().len(), 2);
        {
            let calls = calls.borrow();
            assert_eq!(calls[0].1, "browser_open");
            assert_eq!(calls[0].2["title"], "Shop", "the call's title labels its steps");
            assert_eq!(calls[0].0, crate::agent_bus::mcp_browser::step_request("browser-outer-1", "script-step-1"));
            assert_ne!(calls[0].0, calls[1].0);
        }
        // Same kernel: state kept; a failed step throws BrowserError with its request id.
        let second = run(&session, "browser-outer-2", "Shop", r#"
            try { await browser.tab(guest).click("r1"); } catch (e) { emit({ code: e.code, id: e.requestId }); }
            const shot = await browser.tab(guest).screenshot();
            emitImage(shot);
            return state.count;"#, &mut wire).unwrap();
        let b = body(&second);
        assert_eq!(b["kernel"]["fresh"], false);
        assert!(b["output"].as_str().unwrap().contains("outcome_unknown"), "{b}");
        assert!(b["output"].as_str().unwrap().contains(&crate::agent_bus::mcp_browser::step_request("browser-outer-2", "script-step-1")));
        assert_eq!(b["steps"][0]["error"], "outcome_unknown");
        assert_eq!(b["steps"][0]["kind"], "click", "act steps carry their kind for the timeline");
        assert_eq!(second.content["content"][1]["type"], "image");
        assert!(!second.content.to_string().contains("img-1\"") || second.content["content"].as_array().unwrap().len() == 2);
        // Errors in the code itself are results, not transport failures.
        let third = run(&session, "browser-outer-3", "Shop", "throw new TypeError('boom')", &mut wire).unwrap();
        assert!(third.failed);
        assert_eq!(body(&third)["error"]["name"], "TypeError");
        // Reset: variables gone, new epoch.
        reset(&session);
        let fourth = run(&session, "browser-outer-4", "Shop", "return typeof guest", &mut wire).unwrap();
        let b = body(&fourth);
        assert_eq!(b["kernel"]["fresh"], true);
        assert_eq!(b["output"], "undefined");
        assert_eq!(b["kernel"]["epoch"], 2);
        // No step outside a running call: a step started after the call ends is refused in the kernel.
        let fifth = run(&session, "browser-outer-5", "Shop", "globalThis.late = browser.list().catch(e => e.code); return 'x'", &mut wire).unwrap();
        assert_eq!(body(&fifth)["ok"], true);
        let sixth = run(&session, "browser-outer-6", "Shop", "return await late", &mut wire).unwrap();
        let output = body(&sixth)["output"].clone();
        assert!(output == "script_not_running" || body(&sixth)["steps"].as_array().unwrap().len() <= 1, "{output}");
        reset(&session);
    }

    #[test]
    fn browser_files_script_credits_waiting_for_real_transfer_only() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("browser-files-budget-{}", uuid::Uuid::new_v4());
        let mut executed = Vec::new();
        let result = run_with_transport(&session, "file", "Transfer", r#"
            const t = browser.tab('g');
            await t.setFiles('r1', ['cutex:file/example']);
            return (await t.downloads()).kind;
        "#, Duration::from_secs(1), Duration::from_secs(8), &mut |_, tool, args, until| {
            executed.push(args["mode"].clone());
            if args["mode"] == "set" {
                assert_eq!(tool, "browser_files");
                assert!(until.is_some_and(|t| t > Instant::now()));
                std::thread::sleep(Duration::from_millis(1120));
            } else {
                assert!(until.is_none());
            }
            text_content(&json!({"kind":"tab.files"}))
        }).unwrap();
        assert_eq!(body(&result)["output"], "tab.files");
        assert_eq!(executed, [json!("set"), json!("downloads")]);
        reset(&session);

        let result = run_with_transport(&session, "check", "Preflight", r#"
            const t = browser.tab('g');
            await t.setFiles('r1', ['cutex:file/example'], {checkOnly:true});
            await t.downloads();
        "#, Duration::from_secs(1), Duration::from_secs(8), &mut |_, _, args, until| {
            assert_eq!(args["checkOnly"], true);
            assert!(until.is_none());
            std::thread::sleep(Duration::from_millis(1120));
            text_content(&json!({"kind":"tab.files"}))
        }).unwrap();
        assert_eq!(body(&result)["error"]["code"], "script_timeout");
        reset(&session);
    }

    #[test]
    fn browser_files_node_methods_keep_checks_reads_and_writes_separate() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("browser-files-{}", uuid::Uuid::new_v4());
        let mut calls = Vec::new();
        let run = run(&session, "outer", "Task files", r#"
            const t = browser.tab('g');
            await t.setFiles('r1', ['cutex:file/example'], {checkOnly:true});
            try { await t.setFiles('r1', ['/tmp/file']); } catch (e) {
              if (e.code !== 'invalid_request' || e.requestId) throw e;
            }
            try { await t.setFiles('r1', ['cutex:file/example']); } catch (e) {
              if (e.code !== 'outcome_unknown' || !e.requestId) throw e;
            }
            const list = await t.downloads();
            await t.cancelDownload('0123456789abcdef0123456789abcdef');
            return list.mode;
        "#, &mut |id, tool, args| {
            calls.push((tool.to_owned(), args.clone()));
            if args["mode"] == "set" && args["checkOnly"].is_null() {
                return crate::agent_bus::mcp_browser::tag_request(crate::agent_bus::mcp_browser::failure("outcome_unknown"), id);
            }
            super::super::results::text_result(json!({"kind":"tab.files","mode":args["mode"]}))
        }).unwrap();
        let result = body(&run);
        assert_eq!(result["output"], "downloads", "{result}");
        assert_eq!(calls.len(), 4);
        assert!(calls.iter().all(|(tool, args)| tool == "browser_files" && args["guestId"] == "g" && args["title"] == "Task files"));
        assert_eq!(calls[0].1["checkOnly"], true);
        assert_eq!(calls[1].1["fileRefs"], json!(["cutex:file/example"]));
        assert_eq!(result["steps"][1]["kind"], "set");
        assert!(result["steps"][1].get("requestId").is_none());
        assert!(result["steps"][3].get("requestId").is_none());
        assert!(result["steps"][4]["requestId"].is_string());
        assert!(run.outcome_unknown, "a caught uncertain write still marks the script's outcome");
        reset(&session);
    }

    #[test]
    fn script_reads_remain_ephemeral_when_sixteen_writes_are_in_flight() {
        use super::super::{agent_api, commands::AgentCommand};
        let Some(_node) = node_fixture() else { return; };
        let root = std::env::temp_dir().join(format!("browser-reads-{}", uuid::Uuid::new_v4()));
        let repo = RequestIdempotencyRepository::open(&root, "fixture".into()).unwrap();
        let agent = auth::AgentContext { session: format!("cutex.{}", uuid::Uuid::new_v4()),
            runtime: "stock.a".into(), thread: "t".into(), generation: 1,
            turn: "turn".into(), credential_identity: "fixture".into() };
        let prefix = agent_api::prefix(&agent);
        let scope = agent_api::scope(&agent, "d");
        let mut writes = Vec::new();
        let mut reads = Vec::new();
        let run = run(&agent.session, "probe", "Observe", r#"
            const t = browser.tab('g');
            for (let i = 0; i < 16; ++i) {
              try { await t.click('r1'); } catch (e) { if (e.code !== 'outcome_unknown') throw e; }
            }
            await browser.list(); await browser.identities(); await t.read();
            await t.find({text:'page'}); await t.screenshot();
            await t.waitFor({kind:'load',state:'load'});
            await t.click('r1');
        "#, &mut |id, tool, args| {
            let cmd = AgentCommand { request_id: id.into(), tool: tool.into(), arguments: args.clone() };
            cmd.validate().unwrap();
            let canonical = json!({"tool":cmd.tool,"arguments":cmd.arguments});
            match agent_api::begin_command(&repo, &scope, &cmd, true, &canonical).unwrap() {
                BeginRequest::Forward(claim) if args["action"]["kind"] == "click" => {
                    writes.push(claim);
                    crate::agent_bus::mcp_browser::failure("outcome_unknown")
                }
                BeginRequest::Forward(claim) => {
                    repo.complete(&claim, 200, "Browser relay result", json!({"status":"succeeded"})).unwrap();
                    assert!(repo.browser_lookup(&prefix, id).unwrap().is_empty());
                    reads.push(tool.to_owned());
                    super::super::results::text_result(json!({}))
                }
                BeginRequest::CapacityExceeded(full) => {
                    assert_eq!(args["action"]["kind"], "click");
                    let reply = agent_api::Reply::capacity(full);
                    let mut mcp = super::super::results::text_result(reply.value.as_ref().clone());
                    mcp["isError"] = json!(true);
                    mcp
                }
                _ => panic!("unexpected replay"),
            }
        }).unwrap();
        reset(&agent.session);
        let report = body(&run);
        assert_eq!(writes.len(), 16, "{report}");
        assert_eq!(reads, ["browser_list", "browser_identities", "browser_read", "browser_find", "browser_screenshot", "browser_act"], "{report}");
        assert_eq!(report["error"]["details"]["maxRecords"], 16, "{report}");
        assert_eq!(report["error"]["details"]["unresolvedRecords"], 16);
        assert_eq!(report["error"]["details"]["inFlightRecords"], 16);
        assert_eq!(report["error"]["details"]["quotaScope"], "browser_session_in_flight");
        assert_eq!(report["error"]["details"]["recovery"], "wait_for_settlement");
        assert!(report["error"]["details"].get("retryAfterMs").is_none());
        assert!(report["steps"].as_array().unwrap()[16..].iter().all(|s| s.get("requestId").is_none()));
        drop(repo);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn script_refused_before_start_releases_only_its_own_claim_and_reports_capacity() {
        use crate::management::v2::request_idempotency::RetentionPolicy;
        let root = std::env::temp_dir().join(format!("script-cap-{}", uuid::Uuid::new_v4()));
        let repo = RequestIdempotencyRepository::open_with_policy(&root, "fixture".into(),
            RetentionPolicy { max_records: 2, ..Default::default() }).unwrap();
        let agent = auth::AgentContext { session: "cutex.s".into(), runtime: "stock.a".into(),
            thread: "t".into(), generation: 1, turn: "turn".into(), credential_identity: "fixture".into() };
        let prefix = super::super::agent_api::prefix(&agent);
        let mut input = ScriptRequest { request_id: "first".into(), title: Some("Keep state".into()),
            code: Some("state.n = (state.n || 0) + 1".into()), reset: None };
        for code in ["permission_denied", "script_runtime_unavailable", "busy"] {
            let refused = submit_once(&repo, &agent, &input, || Err(RelayError::new(code)));
            assert_eq!(refused.err().unwrap().code, code);
            assert!(repo.browser_lookup(&prefix, "first").unwrap().is_empty());
        }
        let refused = submit_once(&repo, &agent, &input, || Err(RelayError::new("outcome_unknown")));
        assert_eq!(refused.err().unwrap().code, "outcome_unknown");
        assert_eq!(repo.browser_lookup(&prefix, "first").unwrap()[0].state, "outcome_unknown");
        for id in ["live1", "live2"] {
            assert!(matches!(repo.begin_browser_script(&format!("{prefix}script"), id, &json!({}), &agent.session).unwrap(), BeginRequest::Forward(_)));
        }
        let replay = submit_once(&repo, &agent, &input, || panic!("ran twice"));
        assert_eq!(replay.err().unwrap().code, "outcome_unknown");
        input.request_id = "new".into();
        for reset in [None, Some(true)] {
            input.reset = reset;
            if reset.is_some() { input.code = None; input.title = None; }
            let full = submit_once(&repo, &agent, &input, || panic!("full store forwarded")).unwrap();
            assert_eq!(full.status, 503);
            let error = &full.value["error"];
            assert_eq!(error["code"], "idempotency_capacity_exceeded");
            assert_eq!(error["retryable"], true);
            assert_eq!(error["details"]["maxRecords"], 2);
            assert_eq!(error["details"]["inFlightRecords"], 2);
            assert_eq!(error["details"]["recovery"], "wait_for_settlement");
            assert!(error["details"].get("retryAfterMs").is_none());
        }
        assert_eq!(repo.browser_lookup(&prefix, "first").unwrap()[0].state, "outcome_unknown");
        drop(repo);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn script_unknown_survives_pressure_even_when_js_catches_or_visit_wraps_it() {
        use crate::management::v2::request_idempotency::RetentionPolicy;
        let Some(_node) = node_fixture() else { return; };
        let agent = auth::AgentContext { session: format!("cutex.{}", uuid::Uuid::new_v4()),
            runtime: "stock.a".into(), thread: "t".into(), generation: 1,
            turn: "turn".into(), credential_identity: "fixture".into() };
        let prefix = super::super::agent_api::prefix(&agent);
        for (id, code, unknown) in [
            ("caught", "try { await browser.tab('g').click('r1') } catch (_) {} return 42", true),
            ("visit", "await browser.tab('g').visit(['https://example.test/a','https://example.test/b'])", true),
            ("timeout", "await new Promise(() => {})", true),
            ("lost", "state.n = 1", true),
            ("exception", "throw new Error('ordinary failure')", false),
            ("forged", "throw new BrowserError({code:'outcome_unknown'})", false),
            ("read", "await browser.tab('g').read()", false),
        ] {
            let root = std::env::temp_dir().join(format!("script-lru-{}", uuid::Uuid::new_v4()));
            let repo = RequestIdempotencyRepository::open_with_policy(&root, "fixture".into(),
                RetentionPolicy { max_records: 1, ..Default::default() }).unwrap();
            let input = ScriptRequest { request_id: id.into(), title: Some("Check".into()), code: Some(code.into()), reset: None };
            let mut sends = 0;
            let reply = submit_once(&repo, &agent, &input, || {
                if id == "lost" {
                    let slot = kernel_for(&agent.session)?;
                    let mut running = RunningKernel::acquire(&agent.session, &slot, Instant::now() + SCRIPT_BUDGET)?;
                    let kernel = running.kernel.as_mut().unwrap();
                    kernel.child.kill().unwrap();
                    kernel.child.wait().unwrap();
                    running.recycle();
                }
                let budget = if id == "timeout" { Duration::from_millis(500) } else { SCRIPT_BUDGET };
                run_with_budget(&agent.session, id, "Check", code, budget, &mut |request, _, _| {
                    sends += 1;
                    if id == "visit" && sends <= 2 {
                        return text_content(&json!({"ok":true}));
                    }
                    crate::agent_bus::mcp_browser::tag_request(crate::agent_bus::mcp_browser::failure("outcome_unknown"), request)
                })
            }).unwrap();
            let value: Value = serde_json::from_str(reply.value["content"][0]["text"].as_str().unwrap()).unwrap();
            if id == "timeout" { assert_eq!(value["error"]["code"], "script_timeout"); }
            if id == "lost" { assert_eq!(value["error"]["code"], "kernel_lost"); }
            if id == "caught" { assert_eq!(value["ok"], true); assert_eq!(sends, 1); }
            if id == "visit" { assert_eq!(sends, 3, "{value}"); }
            if id == "read" { assert_eq!(sends, 1); }
            if unknown {
                // Historical unknowns protect the old ID without occupying
                // the only live slot. A new write then fills that slot.
                let scope = format!("{prefix}script");
                assert!(matches!(repo.begin_browser_script(&scope, "pressure", &json!({}), &agent.session).unwrap(), BeginRequest::Forward(_)));
                assert!(matches!(repo.begin_browser_script(&scope, "more", &json!({}), &agent.session).unwrap(), BeginRequest::CapacityExceeded(_)));
                assert_eq!(repo.browser_lookup(&prefix, id).unwrap()[0].state, "outcome_unknown");
                let replay = submit_once(&repo, &agent, &input, || panic!("re-executed {id}"));
                assert_eq!(replay.err().unwrap().code, "outcome_unknown");
            } else {
                assert_eq!(repo.browser_lookup(&prefix, id).unwrap()[0].state, "completed", "{id}");
                assert_eq!(submit_once(&repo, &agent, &input, || panic!("re-executed {id}")).unwrap().status, 200);
            }
            drop(repo);
            std::fs::remove_dir_all(root).unwrap();
        }
        reset(&agent.session);
    }

    #[test]
    fn script_capacity_error_preserves_only_bounded_retry_counts() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("cutex.script-{}", uuid::Uuid::new_v4());
        let expected = json!({"maxRecords":20000,"unresolvedRecords":20000,"inFlightRecords":0,
            "quotaScope":"browser_history","recovery":"wait_for_expiry","retryAfterMs":604800000});
        let mut wire = |_: &str, _: &str, _: &Value| {
            let mut details = expected.clone();
            details["private"] = json!("drop");
            let error = json!({"error":{"code":"idempotency_capacity_exceeded","retryable":true,"details":details}});
            json!({"isError":true,"content":[{"type":"text","text":error.to_string()}]})
        };
        let result = run(&session, "full", "Open", "await browser.open('https://example.com/')", &mut wire).unwrap();
        let caught = run(&session, "caught", "Open", "try { await browser.open('https://example.com/') } catch(e) { return e.details }", &mut wire).unwrap();
        let visit = run(&session, "visit", "Visit", "await browser.tab('g').visit(['https://example.com/'])", &mut wire).unwrap();
        let invalid = run(&session, "invalid", "Observe", r#"
            throw new BrowserError({code:'idempotency_capacity_exceeded',details:{
              maxRecords:0,unresolvedRecords:-1,inFlightRecords:0.5,retryAfterMs:604800001,field:'private',quotaScope:'private',recovery:'private'
            }});
        "#, &mut |_, _, _| panic!("no browser steps")).unwrap();
        reset(&session);
        assert_eq!(body(&invalid)["error"]["details"], json!({}));
        assert_eq!(serde_json::from_str::<Value>(body(&caught)["output"].as_str().unwrap()).unwrap(), expected);
        assert_eq!(body(&visit)["error"]["details"], expected);
        let parsed = body(&result);
        assert_eq!(parsed["error"]["details"], expected);
        assert_eq!(parsed["error"]["retryable"], true);
        assert!(parsed["steps"][0].get("requestId").is_none());
    }

    #[test]
    fn script_quick_reference_and_key_errors_survive_the_kernel() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("cutex.script-{}", uuid::Uuid::new_v4());
        let mut local = |_: &str, _: &str, _: &Value| -> Value { panic!("local step reached wire") };
        let help = run(&session, "help", "Help", r#"
            const quick = await browser.docs("act", {compact:true});
            return [quick.keys, quick.dialog.order];"#, &mut local).unwrap();
        let output = body(&help)["output"].as_str().unwrap().to_owned();
        assert!(output.contains("ArrowRight") && output.contains("BEFORE"));
        let call = "await browser.tab('g').press('r','not_a_public_value')";
        let caught = run(&session, "caught-key", "Key", &format!("try {{ {call} }} catch(e) {{ return {{message:e.message,details:e.details}} }}"), &mut local).unwrap();
        let exposed: Value = serde_json::from_str(body(&caught)["output"].as_str().unwrap()).unwrap();
        let uncaught = run(&session, "uncaught-key", "Key", call, &mut local).unwrap();
        let failure = body(&uncaught);
        assert_eq!(exposed["details"], failure["error"]["details"]);
        assert_eq!(exposed["message"], failure["error"]["message"]);
        assert_eq!(exposed["details"][0], json!({
            "field":"args.action.key", "rule":"supported_key","stage":"validate_action","reason":"unsupported_key"
        }));
        assert!(exposed["message"].as_str().unwrap().contains("ArrowRight"));
        assert!(!failure.to_string().contains("not_a_public_value"));
        assert!(failure["steps"][0].get("requestId").is_none());
        let hint = run(&session, "hint", "Hint", "await browser.claim('test',{urlHint:'not a URL'})", &mut local).unwrap();
        assert_eq!(body(&hint)["error"]["details"][0]["field"], "args.urlHint");
        reset(&session);
    }

    #[test]
    fn script_quick_reference_examples_run_in_the_documented_order() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("cutex.script-{}", uuid::Uuid::new_v4());
        let help = run(&session, "docs", "Help", r#"
            return [await browser.docs('script'), await browser.docs('dialog')]"#,
            &mut |_, _, _| panic!("docs reached wire")).unwrap();
        let docs: Value = serde_json::from_str(body(&help)["output"].as_str().unwrap()).unwrap();
        let mut calls = Vec::new();
        let mut wire = |_: &str, tool: &str, args: &Value| {
            let kind = args["action"]["kind"].as_str().unwrap_or(tool);
            calls.push(kind.to_owned());
            let value = match kind {
                "browser_open" => json!({"tab":{"guestId":"g"}}),
                "browser_find" | "browser_read" => json!({"nodes":[{"ref":"r"}]}),
                "dialog" => {
                    if args["action"]["response"] == "accept" {
                        assert_eq!(args["action"]["promptText"], "hi");
                    }
                    json!({})
                }
                _ => json!({}),
            };
            json!({"content":[{"type":"text","text":value.to_string()}]})
        };
        for (index, name, prelude) in [
            (0, "start", "const url = 'https://example.test/';"),
            (0, "act", ""),
            (1, "prompt", "const t = state.t, ref = 'r';"),
            (1, "cancel", "const t = state.t, ref = 'r';"),
        ] {
            let code = format!("{prelude}{}", docs[index][name].as_str().unwrap());
            let result = body(&run(&session, name, "Example", &code, &mut wire).unwrap());
            assert_eq!(result["ok"], true, "{result}");
        }
        assert_eq!(calls, ["browser_open", "browser_read", "browser_find", "click", "wait", "browser_read",
            "dialog", "click", "browser_read", "dialog", "click", "browser_read"]);
        reset(&session);
    }

    #[test]
    fn script_target_refusals_keep_fields_and_dispatched_ids() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("cutex.script-{}", uuid::Uuid::new_v4());
        for (code, stage, rule, reason) in [
            ("unsupported_operation", "resolve_target", "main_frame_only", "unsupported_frame"),
            ("invalid_request", "check_target", "actionable_element", "covered"),
        ] {
            let details = json!({"stage":stage,"field":"ref","rule":rule,"reason":reason});
            let mut wire = |request: &str, tool: &str, _: &Value| {
                assert_eq!(tool, "browser_act");
                let problem = json!({"error":{"code":code,"requestId":request,"details":details}});
                json!({"isError":true,"content":[{"type":"text","text":problem.to_string()}]})
            };
            let call = "await browser.tab('g').click('r')";
            let caught = run(&session, &format!("caught-{reason}"), "Click",
                &format!("try {{ {call} }} catch(e) {{ return {{code:e.code,details:e.details,requestId:e.requestId}} }}"), &mut wire).unwrap();
            let report = body(&caught);
            let caught: Value = serde_json::from_str(report["output"].as_str().unwrap()).unwrap();
            let uncaught = body(&run(&session, reason, "Click", call, &mut wire).unwrap());
            for (err, step) in [(&caught, &report["steps"][0]), (&uncaught["error"], &uncaught["steps"][0])] {
                assert_eq!(err["code"], code);
                assert_eq!(err["details"], details);
                assert!(err["requestId"].is_string());
                assert_eq!(err["requestId"], step["requestId"]);
            }
        }
        reset(&session);
    }

    #[test]
    fn uncaught_script_error_keeps_the_dispatched_receipt_and_bounded_detail() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("cutex.script-{}", uuid::Uuid::new_v4());
        let mut wire = |request: &str, _tool: &str, _: &Value| {
            let error_body = json!({"error":{"code":"invalid_request","requestId":request,"details":{
                "field":"reservation","rule":"match_pending_tab_and_partition","reason":"mount_reservation_mismatch","private":"drop"}}});
            json!({"isError":true,"content":[{"type":"text","text":error_body.to_string()}]})
        };
        let dispatched = run(&session, "mount", "Mount", "await browser.open('https://example.com/')", &mut wire).unwrap();
        let result = body(&dispatched);
        assert_eq!(result["steps"][0]["requestId"], result["error"]["requestId"]);
        assert!(result["error"]["requestId"].is_string());
        assert_eq!(result["error"]["details"], json!({"field":"reservation","rule":"match_pending_tab_and_partition","reason":"mount_reservation_mismatch"}));
        let local = run(&session, "bad-url", "Mount", "await browser.open('not a URL')", &mut |_, _, _| panic!("invalid input reached wire")).unwrap();
        let result = body(&local);
        assert!(result["error"].get("requestId").is_none());
        assert!(result["steps"][0].get("requestId").is_none());
        assert_eq!(result["error"]["details"][0]["field"], "args.url");
        let unknown = run(&session, "unknown", "Mount", "await browser.tab('g1').click('r1')", &mut |id, _, _|
            crate::agent_bus::mcp_browser::tag_request(crate::agent_bus::mcp_browser::failure("outcome_unknown"), id)).unwrap();
        let result = body(&unknown);
        assert!(result["error"]["message"].as_str().unwrap().contains("First call browser.status(requestId)"));
        assert_eq!(result["steps"][0]["requestId"], result["error"]["requestId"]);
        reset(&session);
    }

    #[test]
    fn browser_script_evidence_survives_catch_uncaught_and_status_without_replay() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("script-evidence-{}", uuid::Uuid::new_v4());
        let evid = json!({"downAck":true,"before":"visible sample","verified":false});
        let flags = json!({"downAck":true,"verified":false});
        let mut write_calls = Vec::<String>::new();
        let mut wire = |id: &str, tool: &str, args: &Value| {
            if tool == "browser_status_lookup" {
                assert_eq!(args["requestId"], write_calls.last().unwrap().as_str());
                return super::super::results::text_result(json!({"status":"outcome_unknown","evidence":evid}));
            }
            assert_eq!(tool, "browser_act");
            write_calls.push(id.to_string());
            let problem = json!({"error":{"code":"outcome_unknown","requestId":id,
                "details":{"reason":"input_ack_lost","evidence":evid}}});
            json!({"isError":true,"content":[{"type":"text","text":problem.to_string()}]})
        };
        let caught = run(&session, "catch-evidence", "Fixture", r#"
            try { await browser.tab('g').click('r') }
            catch (e) { return { evidence:e.details.evidence, id:e.requestId, status:await browser.status(e.requestId) } }
        "#, &mut wire).unwrap();
        let report = body(&caught);
        let output: Value = serde_json::from_str(report["output"].as_str().unwrap()).unwrap();
        assert_eq!(output["evidence"], evid);
        assert_eq!(output["status"]["evidence"], flags);
        assert_eq!(output["id"], report["steps"][0]["requestId"]);
        assert_eq!(report["steps"][0]["evidence"], flags);
        assert!(caught.outcome_unknown);
        let uncaught = run(&session, "uncaught-evidence", "Fixture", "await browser.tab('g').click('r')", &mut wire).unwrap();
        let report = body(&uncaught);
        assert_eq!(report["error"]["details"]["evidence"], evid);
        assert_eq!(report["error"]["requestId"], report["steps"][0]["requestId"]);
        assert!(!report["steps"].to_string().contains("visible sample"));
        assert_eq!(write_calls.len(), 2);
        assert_ne!(write_calls[0], write_calls[1]);

        let partial = json!([
            {"status":"done","evidence":{"after":false,"verified":true}},
            {"status":"failed","code":"outcome_unknown","evidence":{"downAck":true}},
            {"status":"not_run"}
        ]);
        let mut forwards = 0;
        let batch = run(&session, "partial", "Fixture", r#"
            await browser.tab('g').actBatch([{kind:'check',ref:'r1'}, {kind:'fill',ref:'r2',text:'a'}, {kind:'click',ref:'r3'}])
        "#, &mut |id, tool, args| {
            assert_eq!(tool, "browser_act");
            assert_eq!(args["actions"].as_array().unwrap().len(), 3);
            forwards += 1;
            let answer = json!({"kind":"tab.actBatch","steps":partial,
                "error":{"code":"outcome_unknown","requestId":id}});
            json!({"isError":true,"content":[{"type":"text","text":answer.to_string()}]})
        }).unwrap();
        assert_eq!(forwards, 1);
        assert!(batch.outcome_unknown);
        let report = body(&batch);
        assert_eq!(report["error"]["steps"], partial);
        assert_eq!(report["steps"][0]["steps"][0]["evidence"], json!({"verified":true}));
        assert_eq!(report["steps"][0]["steps"][2]["status"], "not_run");
        reset(&session);
    }

    #[test]
    fn script_past_its_budget_loses_only_its_kernel() {
        let Some(_node) = node_fixture() else { return; };
        // Exercise the stop path with a CPU loop: the sync budget stops it.
        let session = format!("cutex.script-{}", uuid::Uuid::new_v4());
        let mut wire = |_: &str, _: &str, _: &Value| -> Value { panic!("no step expected") };
        let result = run(&session, "browser-loop", "Loop", "state.x = 1; return 1", &mut wire).unwrap();
        assert_eq!(body(&result)["ok"], true);
        assert!(registry().lock().unwrap().kernels.contains_key(&session));
        reset(&session);
        assert!(!registry().lock().unwrap().kernels.contains_key(&session));
    }

    #[test]
    fn idle_kernels_are_reaped_after_turn_end_or_long_idle() {
        let Some(_node) = node_fixture() else { return; };
        let session = format!("cutex.script-{}", uuid::Uuid::new_v4());
        let mut wire = |_: &str, _: &str, _: &Value| -> Value { panic!("no step expected") };
        run(&session, "browser-idle", "Idle", "return 1", &mut wire).unwrap();
        reap(Instant::now());
        assert!(registry().lock().unwrap().kernels.contains_key(&session), "a running turn keeps its kernel");
        turn_completed(&session);
        reap(Instant::now() + IDLE_AFTER_TURN + Duration::from_secs(1));
        assert!(!registry().lock().unwrap().kernels.contains_key(&session), "reclaimed after turn end");
    }
}

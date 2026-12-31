//! Long-lived app-server client ownership for the host management process.

use crate::platform::lock_accounting::checked_operation;
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::Context;
use chrono::Utc;
use serde_json::Value;

use super::bus_bridge::AppServerAgentBusBridge;
use super::bus_bridge::AppServerAgentBusBridgeOptions;
use super::bus_bridge::AppServerAgentBusBridgeStatus;
use super::bus_bridge::InterAgentMessageSubmitter;
use super::bus_bridge::RuntimeAgentBus;
use super::client::AppServerClient;
use super::client::AppServerClientOptions;
use super::client::AppServerEndpoint;
use super::client::AppServerEvent;
use super::client::AppServerHandle;
use super::commands::AppServerCommands;
use super::commands::ThreadResumeParams;
use super::commands::ThreadStartParams;
use super::commands::TurnInterruptParams;
use super::journal::AppServerSchemaIdentity;
use super::journal::DiagnosticJournal;
use super::journal::DiagnosticJournalOptions;
use super::protocol::InboundMessage;
use super::runtime::endpoint_from_runtime_binding;
use crate::session::model::CutexAppServerRuntimeBinding;

const EVENT_POLL_INTERVAL: Duration = Duration::from_millis(100);

struct AppServerControlSubmitter {
    endpoint: AppServerEndpoint,
    connection: Mutex<ControlSlot>,
}

// Each vacancy also has an identity. A slow handshake cannot fill the slot
// after another connection was installed and retired in the meantime.
#[derive(Default)]
struct ControlSlot {
    generation: Arc<()>,
    current: Option<Arc<AppServerControlConnection>>,
}

impl AppServerControlSubmitter {
    fn new(endpoint: AppServerEndpoint) -> Self {
        Self {
            endpoint,
            connection: Mutex::default(),
        }
    }

    fn slot(&self) -> anyhow::Result<std::sync::MutexGuard<'_, ControlSlot>> {
        self.connection.lock()
            .map_err(|_| anyhow::anyhow!("app-server control connection lock was poisoned"))
    }

    fn acquire(&self) -> anyhow::Result<Arc<AppServerControlConnection>> {
        let generation = {
            let slot = self.slot()?;
            if let Some(current) = &slot.current {
                return Ok(current.clone());
            }
            slot.generation.clone()
        };
        let candidate = Arc::new(AppServerControlConnection::connect(self.endpoint.clone())?);
        // A racing caller may already have installed a connection. Only the
        // winner receives requests. Drop any unused worker outside the lock.
        let selected = {
            let mut slot = self.slot()?;
            anyhow::ensure!(
                Arc::ptr_eq(&generation, &slot.generation),
                "app-server control connection superseded during connect"
            );
            slot.current.get_or_insert_with(|| candidate.clone()).clone()
        };
        Ok(selected)
    }

    fn request<T>(&self, send: impl FnOnce(&AppServerCommands) -> anyhow::Result<T>) -> anyhow::Result<T> {
        let connection = self.acquire()?;
        // A submit can have taken effect even on error. Never replay it.
        let result = send(&connection.commands);
        if result.is_err() {
            let mut slot = self.slot()?;
            if slot.current.as_ref().is_some_and(|current| Arc::ptr_eq(current, &connection)) {
                // Our local Arc keeps shutdown and worker.join outside this lock.
                *slot = ControlSlot::default();
            }
        }
        result
    }
}

impl InterAgentMessageSubmitter for AppServerControlSubmitter {
    fn thread_busy(&self, thread_id: &str) -> anyhow::Result<bool> {
        self.request(|commands| commands.thread_busy(thread_id))
    }

    fn submit_inter_agent_message(
        &self,
        params: &super::commands::ThreadInterAgentMessageParams,
    ) -> anyhow::Result<String> {
        self.request(|commands| commands.submit_inter_agent_message(params))
    }

    fn inter_agent_message_status(
        &self,
        params: &super::commands::ThreadInterAgentMessageStatusParams,
    ) -> anyhow::Result<super::commands::ThreadInterAgentMessageStatusResponse> {
        self.request(|commands| commands.inter_agent_message_status(params))
    }
}

struct AppServerControlConnection {
    commands: AppServerCommands,
    handle: AppServerHandle,
    stop_tx: mpsc::SyncSender<()>,
    worker: Option<JoinHandle<()>>,
}

impl AppServerControlConnection {
    fn connect(endpoint: AppServerEndpoint) -> anyhow::Result<Self> {
        let client = AppServerClient::connect(AppServerClientOptions::new(endpoint))
            .context("failed to connect app-server mailbox control channel")?;
        let handle = client.handle();
        let commands = AppServerCommands::new(handle.clone());
        let (stop_tx, stop_rx) = mpsc::sync_channel(1);
        let worker = thread::spawn(move || drain_control_events(client, stop_rx));
        Ok(Self {
            commands,
            handle,
            stop_tx,
            worker: Some(worker),
        })
    }
}

impl Drop for AppServerControlConnection {
    fn drop(&mut self) {
        let _ = self.handle.shutdown();
        let _ = self.stop_tx.try_send(());
        if let Some(worker) = self.worker.take() {
            let _ = checked_operation!(ThreadWait, worker.join());
        }
    }
}

fn drain_control_events(client: AppServerClient, stop_rx: mpsc::Receiver<()>) {
    loop {
        if stop_rx.try_recv().is_ok() {
            break;
        }
        match client.recv_event_timeout(EVENT_POLL_INTERVAL) {
            Ok(Some(AppServerEvent::Disconnected { .. })) | Err(_) => break,
            Ok(Some(_)) | Ok(None) => {}
        }
    }
}

pub trait AppServerRuntimeEventSink: Send + Sync + 'static {
    /// Process-local status fanout only; no store access, journaling or RPCs.
    fn handle_background_work(&self, _context: &AppServerRuntimeEventContext,
        _work: Option<super::background_work::BackgroundWork>) -> anyhow::Result<()> { Ok(()) }
    /// Ephemeral owner conversations must not enter raw diagnostic files.
    /// Defaults to the existing behavior for all other consumers. This hook
    /// only controls diagnostics; handle_event still receives every event.
    fn should_journal_event(
        &self,
        _context: &AppServerRuntimeEventContext,
        _event: &AppServerEvent,
        _origin: &AppServerHandle,
    ) -> bool {
        true
    }
    /// Hold diagnostics while an ephemeral fork's native id is unresolved.
    /// This never delays event delivery; classification is retried in memory.
    fn should_defer_journal_event(
        &self,
        _context: &AppServerRuntimeEventContext,
        _event: &AppServerEvent,
        _origin: &AppServerHandle,
    ) -> bool {
        false
    }
    /// The worker's connection identity remains stable across same-generation
    /// reconnects, including while an old worker drains its final events.
    fn handle_event_from_connection(
        &self,
        context: &AppServerRuntimeEventContext,
        event: &AppServerEvent,
        _origin: &AppServerHandle,
    ) -> anyhow::Result<()> {
        self.handle_event(context, event)
    }
    fn handle_event(
        &self,
        context: &AppServerRuntimeEventContext,
        event: &AppServerEvent,
    ) -> anyhow::Result<()>;
    /// Single journal writer (`single_writer`): the ledger that decides
    /// which native events this process journals when several processes are
    /// connected to one runtime. `None`: every event (the default).
    fn event_ledger(&self) -> Option<Arc<super::single_writer::Ledger>> {
        None
    }
    /// Passive, once-per-receive presentation ingress, independent of journal
    /// ownership. Never called by takeover replay. Implementations must verify
    /// routing and must not journal text, mutate input/business state or issue
    /// native requests. Activity timestamps may use their existing checkpoint
    /// cadence; no callback may wait for the input admission lane.
    fn handle_live_event_from_connection(
        &self,
        _context: &AppServerRuntimeEventContext,
        _event: &AppServerEvent,
        _origin: &AppServerHandle,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    /// Ephemeral boundary at worker entry/exit. A presentation consumer can
    /// invalidate unfinished text after a lost subscription without inventing
    /// a durable runtime event or entering the input admission lane.
    fn handle_live_connection_boundary(
        &self,
        _context: &AppServerRuntimeEventContext,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    /// An event another process journals: only connection-local claims
    /// (this process's own ephemeral threads) may run; no durable effects.
    fn handle_unowned_event(
        &self,
        _context: &AppServerRuntimeEventContext,
        _event: &AppServerEvent,
        _origin: &AppServerHandle,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

impl<F> AppServerRuntimeEventSink for F
where
    F: Fn(&AppServerRuntimeEventContext, &AppServerEvent) -> anyhow::Result<()>
        + Send
        + Sync
        + 'static,
{
    fn handle_event(
        &self,
        context: &AppServerRuntimeEventContext,
        event: &AppServerEvent,
    ) -> anyhow::Result<()> {
        self(context, event)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppServerRuntimeEventContext {
    pub cutex_session_id: String,
    pub thread_id: String,
    pub runtime_generation: u64,
    pub runtime_backend: String,
    /// Account bound to the authenticated Claude observer at connect time.
    pub claude_account_id: Option<String>,
    /// Exact native initialize capability; absent/false/other JSON types keep
    /// the complete legacy durable-delta and takeover behavior.
    pub full_text_item_terminal: bool,
    pub launched_profile: Option<String>,
    /// Stable id of the launched profile; readers resolve the current name
    /// from it (`current_profile`), so a rename applies to a live runtime.
    pub launched_profile_id: Option<String>,
    /// Actual bootstrap selection and this occurrence's immutable model bindings.
    pub usage: crate::management::v2::usage::UsageRuntimeContext,
    pub schema: AppServerSchemaIdentity,
}

impl AppServerRuntimeEventContext {
    /// The launched profile under its current name (resolved by id).
    pub fn current_profile(&self) -> crate::profiles::identity::LaunchedProfile {
        crate::profiles::identity::LaunchedProfile::resolve(
            self.launched_profile_id.as_deref(),
            self.launched_profile.as_deref(),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppServerManagedRuntimeStatus {
    pub claude_diagnostics: Option<super::claude_diagnostics::ClaudeDiagnostics>,
    pub background_work: Option<super::background_work::BackgroundWork>,
    pub cutex_session_id: String,
    pub thread_id: String,
    pub runtime_generation: u64,
    pub connected: bool,
    pub active_turn_id: Option<String>,
    pub active_turn_observed_at: Option<String>,
    pub thread_status: Option<Value>,
    pub thread_status_observed_at: Option<String>,
    pub thread_settings: Option<Value>,
    pub thread_settings_source: Option<String>,
    pub thread_settings_complete: bool,
    pub thread_settings_observed_at: Option<String>,
    pub runtime_workspace_roots: Option<Value>,
    pub instruction_sources: Option<Value>,
    pub resume_snapshot_observed_at: Option<String>,
    pub work: super::work_state::WorkEvidence,
    pub event_method_counts: HashMap<String, u64>,
    /// Exact same-service context capability negotiated by this launch.
    pub same_service_context_v1: bool,
    pub initialized_user_agent: Option<String>,
    pub last_event_at: Option<String>,
    pub last_error: Option<String>,
}

pub struct TurnReplyFence {
    status: Arc<Mutex<AppServerManagedRuntimeStatus>>,
    revision: u64,
}

impl TurnReplyFence {
    pub fn note(self, turn: &str) {
        let Ok(mut status) = self.status.lock() else { return };
        if !status.connected || turn.is_empty() || status.work.revision != self.revision
            || status.work.ended(turn) || status.active_turn_id.is_some() {
            return;
        }
        status.work.begin(false);
        status.active_turn_id = Some(turn.into());
        status.active_turn_observed_at = Some(Utc::now().to_rfc3339());
    }
}

impl AppServerManagedRuntimeStatus {
    /// The model in a start or resume response is usable before the runtime
    /// sends a complete thread settings notification.
    pub fn image_model_for_occurrence(&self, thread_id: &str, generation: u64) -> Option<&str> {
        if !self.connected || self.thread_id != thread_id || self.runtime_generation != generation {
            return None;
        }
        self.thread_settings
            .as_ref()?
            .get("model")?
            .as_str()
            .filter(|model| !model.trim().is_empty())
    }

    /// A lost observation connection cannot prove either running or idle.
    /// Reconnect replaces this with a fresh thread/resume (rollout) snapshot.
    pub fn mask_disconnected_turn(&mut self) {
        if !self.connected {
            self.claude_diagnostics = None;
            self.background_work = Default::default();
            self.work = Default::default();
            self.active_turn_id = None;
            self.active_turn_observed_at = None;
            self.thread_status = Some(serde_json::json!({"type":"unknown"}));
            self.thread_status_observed_at = None;
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppServerExactRuntimeHandleError {
    StaleGeneration { expected: u64, actual: Option<u64> },
    Unavailable(String),
}

impl std::fmt::Display for AppServerExactRuntimeHandleError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StaleGeneration { expected, actual } => {
                write!(
                    formatter,
                    "app-server runtime generation changed: expected {expected}, actual {}",
                    actual
                        .map(|generation| generation.to_string())
                        .unwrap_or_else(|| "none".to_string())
                )
            }
            Self::Unavailable(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for AppServerExactRuntimeHandleError {}

#[derive(Debug, Clone, PartialEq)]
pub struct AppServerRuntimeConnectResult {
    pub initialize_response: Value,
    pub resume_response: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AppServerRuntimeStartResult {
    pub initialize_response: Value,
    pub start_response: Value,
    pub thread_id: String,
}

enum ThreadBootstrap {
    Resume(ThreadResumeParams),
    Start(ThreadStartParams),
}

/// Effective native config for `cwd` as the app-server itself resolves it
/// (its CODEX_HOME config.toml, `-c` launch overrides, project layers,
/// requirements). `None` when the read fails.
fn read_effective_native_config(
    handle: &AppServerHandle,
    cwd: Option<&std::path::Path>,
) -> Option<Value> {
    let params = match cwd {
        Some(cwd) => serde_json::json!({ "cwd": cwd }),
        None => serde_json::json!({}),
    };
    match handle.request("config/read", params) {
        Ok(response) => match response.get("config") {
            Some(config) if config.is_object() => Some(config.clone()),
            _ => {
                eprintln!("config/read returned no config object; skipping launch augmentation");
                None
            }
        },
        Err(error) => {
            eprintln!("config/read failed; skipping launch augmentation: {error}");
            None
        }
    }
}

/// Resolve cutex launch additions (file-citation / project memory sections and
/// the memory writable root) against the effective native config so they
/// append to, rather than shadow, configured developer instructions and roots.
fn resolve_bootstrap_launch_augmentation(
    handle: &AppServerHandle,
    bootstrap: ThreadBootstrap,
) -> ThreadBootstrap {
    match bootstrap {
        ThreadBootstrap::Resume(mut params) => {
            if let Some(augmentation) = params.launch_augmentation.take() {
                let config = if params.developer_instructions.is_none()
                    || augmentation.memory.is_some()
                    || augmentation.native_subagent.is_some()
                {
                    read_effective_native_config(handle, params.cwd.as_deref())
                } else {
                    None
                };
                let resolved = crate::memory::resolve_launch_augmentation(
                    &augmentation,
                    params.developer_instructions.take(),
                    params.cwd.as_deref(),
                    params.permissions.as_deref(),
                    config.as_ref(),
                );
                params.developer_instructions = resolved.developer_instructions;
                apply_native_subagent_instructions(&mut params.config, resolved.native_subagent_instructions, config.as_ref());
                if resolved.runtime_workspace_roots.is_some() {
                    params.runtime_workspace_roots = resolved.runtime_workspace_roots;
                }
            }
            ThreadBootstrap::Resume(params)
        }
        ThreadBootstrap::Start(mut params) => {
            if let Some(augmentation) = params.launch_augmentation.take() {
                let config = if params.developer_instructions.is_none()
                    || augmentation.memory.is_some()
                    || augmentation.native_subagent.is_some()
                {
                    read_effective_native_config(handle, params.cwd.as_deref())
                } else {
                    None
                };
                let resolved = crate::memory::resolve_launch_augmentation(
                    &augmentation,
                    params.developer_instructions.take(),
                    params.cwd.as_deref(),
                    params.permissions.as_deref(),
                    config.as_ref(),
                );
                params.developer_instructions = resolved.developer_instructions;
                apply_native_subagent_instructions(&mut params.config, resolved.native_subagent_instructions, config.as_ref());
                if resolved.runtime_workspace_roots.is_some() {
                    params.runtime_workspace_roots = resolved.runtime_workspace_roots;
                }
            }
            ThreadBootstrap::Start(params)
        }
    }
}

fn apply_native_subagent_instructions(
    config: &mut Option<std::collections::BTreeMap<String, Value>>,
    instructions: Option<String>,
    effective_config: Option<&Value>,
) {
    let Some(instructions) = instructions else { return; };
    // Old native configFeatureToml accepts only boolean feature flags. Its
    // pinned executable may stay old across a backend upgrade. Require the
    // connected runtime's effective structured feature, never a kit/version
    // label or an unverified requested override. Unknown keeps config intact.
    let structured = effective_config
        .and_then(|config| config.pointer("/features/multi_agent_v2"))
        .and_then(Value::as_object)
        .is_some_and(|feature| feature.get("enabled").is_some_and(Value::is_boolean));
    if !structured { return; }
    let config = config.get_or_insert_with(Default::default);
    const KEY: &str = "features.multi_agent_v2.subagent_developer_instructions";
    // The resolver already includes effective profile child requirements.
    // Installing its complete structured text must not append them a second time.
    config.insert(KEY.into(), Value::String(instructions));
    // Byte-preserving full-history forks otherwise retain the parent's old
    // developer identity before the child override. Re-render that prefix;
    // the native runtime still keeps the conversation/task history.
    config.insert("features.multi_agent_v2.preserve_fork_prefix".into(), Value::Bool(false));
}

struct AppServerRuntimeBootstrapResult {
    initialize_response: Value,
    thread_response: Value,
    thread_id: String,
}

#[derive(Clone)]
pub struct AppServerRuntimeManager {
    runtimes: Arc<Mutex<HashMap<String, ManagedRuntime>>>,
    event_sink: Arc<dyn AppServerRuntimeEventSink>,
}

impl AppServerRuntimeManager {
    pub fn supports_cutex_ingress(&self, cutex_session_id: &str) -> anyhow::Result<bool> {
        let runtimes = self
            .runtimes
            .lock()
            .map_err(|_| anyhow::anyhow!("runtime lock unavailable"))?;
        Ok(runtimes
            .get(cutex_session_id)
            .is_some_and(|runtime| runtime.supports_cutex_ingress))
    }
    pub fn new(event_sink: Arc<dyn AppServerRuntimeEventSink>) -> Self {
        Self {
            runtimes: Arc::new(Mutex::new(HashMap::new())),
            event_sink,
        }
    }

    pub fn without_event_sink() -> Self {
        Self::new(Arc::new(
            |_: &AppServerRuntimeEventContext, _: &AppServerEvent| Ok(()),
        ))
    }

    pub fn connect_binding(
        &self,
        cutex_session_id: &str,
        binding: &CutexAppServerRuntimeBinding,
        resume: ThreadResumeParams,
        runtime_generation: u64,
        runtime_backend: &str,
    ) -> anyhow::Result<AppServerRuntimeConnectResult> {
        self.connect_binding_with_startup_deadline(
            cutex_session_id, binding, resume, runtime_generation, runtime_backend, None,
        )
    }

    pub fn connect_binding_with_startup_deadline(
        &self,
        cutex_session_id: &str,
        binding: &CutexAppServerRuntimeBinding,
        resume: ThreadResumeParams,
        runtime_generation: u64,
        runtime_backend: &str,
        startup_deadline: Option<Instant>,
    ) -> anyhow::Result<AppServerRuntimeConnectResult> {
        let endpoint = endpoint_from_runtime_binding(binding)?;
        self.connect_endpoint_with_profile(
            cutex_session_id,
            endpoint,
            binding.diagnostic_journal_path.clone(),
            AppServerSchemaIdentity {
                version: binding.schema_version.clone(),
                sha256: binding.schema_sha256.clone(),
            },
            ThreadBootstrap::Resume(resume),
            runtime_generation,
            runtime_backend,
            binding.launched_profile.clone(),
            // r217 binding (name only): the profile that held the name at
            // launch (rename history), not whoever holds it now.
            binding.current_launched_profile_ref().id,
            startup_deadline,
            None,
        )
        .map(|result| AppServerRuntimeConnectResult {
            initialize_response: result.initialize_response,
            resume_response: result.thread_response,
        })
    }

    /// A non-Codex adapter supplies its own authenticated endpoint and schema.
    /// It still uses the common bounded reader, diagnostics and state projection.
    pub fn connect_adapter(&self, observation: crate::runtime::claude::ClaudeObservation) -> anyhow::Result<AppServerRuntimeConnectResult> {
        use crate::runtime::claude_accounts;
        let claude_account_id = claude_accounts::session_account_id(
            &claude_accounts::load_cached(), &observation.record,
        ).filter(|id| id != "removed:unresolved");
        self.connect_endpoint_with_profile(
            &observation.record.cutex_session_id,
            observation.endpoint,
            observation.diagnostic_path.to_string_lossy().into_owned(),
            observation.schema,
            ThreadBootstrap::Resume(observation.resume),
            observation.record.runtime_generation,
            "claude_subscription",
            // Usage rows carry the session's profile (Claude API-account quota).
            observation.record.profile.clone(),
            None,
            None,
            claude_account_id,
        ).map(|result| AppServerRuntimeConnectResult {
            initialize_response: result.initialize_response,
            resume_response: result.thread_response,
        })
    }

    /// Connect one newly launched app-server occurrence by invoking native
    /// `thread/start`. This is intentionally separate from normal durable
    /// runtime recovery, which must always resume its recorded thread.
    pub fn connect_new_thread_binding(
        &self,
        cutex_session_id: &str,
        binding: &CutexAppServerRuntimeBinding,
        start: ThreadStartParams,
        runtime_generation: u64,
        runtime_backend: &str,
    ) -> anyhow::Result<AppServerRuntimeStartResult> {
        let endpoint = endpoint_from_runtime_binding(binding)?;
        self.connect_endpoint_with_profile(
            cutex_session_id,
            endpoint,
            binding.diagnostic_journal_path.clone(),
            AppServerSchemaIdentity {
                version: binding.schema_version.clone(),
                sha256: binding.schema_sha256.clone(),
            },
            ThreadBootstrap::Start(start),
            runtime_generation,
            runtime_backend,
            binding.launched_profile.clone(),
            // r217 binding (name only): the profile that held the name at
            // launch (rename history), not whoever holds it now.
            binding.current_launched_profile_ref().id,
            None,
            None,
        )
        .map(|result| AppServerRuntimeStartResult {
            initialize_response: result.initialize_response,
            start_response: result.thread_response,
            thread_id: result.thread_id,
        })
    }

    pub fn commands(&self, cutex_session_id: &str) -> anyhow::Result<AppServerCommands> {
        Ok(AppServerCommands::new(self.handle(cutex_session_id)?))
    }

    /// Interrupt the currently running turn, if this runtime has one.
    ///
    /// The app-server does not acknowledge `turn/interrupt` until it has emitted
    /// the terminal `turn/completed` notification. Callers should then stop the
    /// app-server gracefully so its normal shutdown path flushes the rollout.
    pub fn interrupt_active_turn(&self, cutex_session_id: &str) -> anyhow::Result<Option<String>> {
        let Some(status) = self.status(cutex_session_id)? else {
            return Ok(None);
        };
        if !status.connected {
            return Ok(None);
        }
        let Some(turn_id) = status.active_turn_id else {
            return Ok(None);
        };
        self.commands(cutex_session_id)?
            .turn_interrupt(&TurnInterruptParams {
                thread_id: status.thread_id,
                turn_id: turn_id.clone(),
            })
            .with_context(|| {
                format!("failed to interrupt active turn {turn_id} for runtime {cutex_session_id}")
            })?;
        Ok(Some(turn_id))
    }

    pub fn handle(&self, cutex_session_id: &str) -> anyhow::Result<AppServerHandle> {
        let runtimes = self
            .runtimes
            .lock()
            .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?;
        let runtime = runtimes
            .get(cutex_session_id)
            .with_context(|| format!("app-server runtime is not connected: {cutex_session_id}"))?;
        if let Some(reason) = runtime.handle.disconnect_reason() {
            anyhow::bail!("app-server control connection failed: {reason}");
        }
        let connected = runtime
            .status
            .lock()
            .map_err(|_| anyhow::anyhow!("app-server runtime status lock was poisoned"))?
            .connected
            && runtime.runtime_alive.load(Ordering::Acquire);
        if !connected {
            anyhow::bail!("app-server runtime is disconnected: {cutex_session_id}");
        }
        Ok(runtime.handle.clone())
    }

    pub fn handle_for_generation(
        &self,
        cutex_session_id: &str,
        expected_generation: u64,
    ) -> Result<AppServerHandle, AppServerExactRuntimeHandleError> {
        let runtimes = self.runtimes.lock().map_err(|_| {
            AppServerExactRuntimeHandleError::Unavailable(
                "app-server runtime manager lock was poisoned".to_string(),
            )
        })?;
        let Some(runtime) = runtimes.get(cutex_session_id) else {
            return Err(AppServerExactRuntimeHandleError::StaleGeneration {
                expected: expected_generation,
                actual: None,
            });
        };
        let status = runtime.status.lock().map_err(|_| {
            AppServerExactRuntimeHandleError::Unavailable(
                "app-server runtime status lock was poisoned".to_string(),
            )
        })?;
        if status.runtime_generation != expected_generation {
            return Err(AppServerExactRuntimeHandleError::StaleGeneration {
                expected: expected_generation,
                actual: Some(status.runtime_generation),
            });
        }
        if let Some(reason) = runtime.handle.disconnect_reason() {
            return Err(AppServerExactRuntimeHandleError::Unavailable(format!(
                "app-server control connection failed: {reason}"
            )));
        }
        if !status.connected || !runtime.runtime_alive.load(Ordering::Acquire) {
            return Err(AppServerExactRuntimeHandleError::Unavailable(format!(
                "app-server runtime is disconnected: {cutex_session_id}"
            )));
        }
        Ok(runtime.handle.clone())
    }

    /// 057: exact connection capability, discarded with the runtime generation.
    /// A missing/unknown flag must never authorize reserving other inputs.
    pub fn owner_carries_supported(&self, session: &str, generation: u64) -> bool {
        let Ok(runtimes) = self.runtimes.lock() else { return false };
        let Some(runtime) = runtimes.get(session) else { return false };
        let Ok(status) = runtime.status.lock() else { return false };
        status.connected && status.runtime_generation == generation
            && runtime.runtime_alive.load(Ordering::Acquire)
            && runtime.handle.disconnect_reason().is_none()
            && runtime.supports_owner_carries
    }

    pub fn owner_input_batch_supported(&self, session: &str, generation: u64) -> bool {
        let Ok(runtimes) = self.runtimes.lock() else { return false };
        let Some(runtime) = runtimes.get(session) else { return false };
        let Ok(status) = runtime.status.lock() else { return false };
        status.connected && status.runtime_generation == generation
            && runtime.runtime_alive.load(Ordering::Acquire)
            && runtime.handle.disconnect_reason().is_none() && runtime.supports_owner_input_batch
    }

    /// 057 §6: the runtime can give back a dropped steer's carried notes.
    pub fn owner_carry_return_supported(&self, session: &str, generation: u64) -> bool {
        let Ok(runtimes) = self.runtimes.lock() else { return false };
        let Some(runtime) = runtimes.get(session) else { return false };
        let Ok(status) = runtime.status.lock() else { return false };
        status.connected && status.runtime_generation == generation && runtime.supports_owner_carry_return
    }

    /// Best-effort initial placement of an owner receipt only. Never use this
    /// for admission or turn targeting. Do not wait for the runtime manager,
    /// inspect the transport, or clone a complete runtime status on intake.
    /// None means no confirmed connection, Some(false) means connected idle.
    pub fn turn_running_hint(&self, session: &str) -> Option<bool> {
        let status = {
            let runtimes = self.runtimes.try_lock().ok()?;
            let runtime = runtimes.get(session)?;
            if !runtime.runtime_alive.load(Ordering::Acquire) { return None }
            runtime.status.clone()
        };
        let snapshot = status.try_lock().ok()?;
        snapshot.connected.then_some(snapshot.active_turn_id.is_some())
    }

    pub fn status(
        &self,
        cutex_session_id: &str,
    ) -> anyhow::Result<Option<AppServerManagedRuntimeStatus>> {
        let status = {
            let runtimes = self
                .runtimes
                .lock()
                .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?;
            runtimes
                .get(cutex_session_id)
                .map(|runtime| (runtime.status.clone(), runtime.runtime_alive.clone(), runtime.handle.clone()))
        };
        status
            .map(|(status, runtime_alive, handle)| {
                status
                    .lock()
                    .map(|status| {
                        let mut status = status.clone();
                        if !runtime_alive.load(Ordering::Acquire) {
                            status.connected = false;
                        }
                        if let Some(reason) = handle.disconnect_reason() {
                            status.connected = false;
                            status.last_error = Some(reason);
                        }
                        status.mask_disconnected_turn();
                        status
                    })
                    .map_err(|_| anyhow::anyhow!("app-server runtime status lock was poisoned"))
            })
            .transpose()
    }

    /// The exact launch-time developer override, including Cutex augmentation.
    /// Runtime memory only; never part of public status or a durable record.
    pub fn developer_instructions_for_generation(
        &self,
        session: &str,
        generation: u64,
    ) -> anyhow::Result<Option<String>> {
        let runtimes = self.runtimes.lock()
            .map_err(|_| anyhow::anyhow!("runtime manager lock poisoned"))?;
        let runtime = runtimes.get(session).context("runtime not connected")?;
        let status = runtime.status.lock()
            .map_err(|_| anyhow::anyhow!("runtime status lock poisoned"))?;
        anyhow::ensure!(
            status.runtime_generation == generation
                && status.connected
                && runtime.runtime_alive.load(Ordering::Acquire),
            "runtime generation changed"
        );
        Ok(runtime.developer_instructions.clone())
    }

    /// Pin the exact observer, without keeping any lock across the native RPC.
    /// A replacement connection has a different status cell, even at the same generation.
    pub fn turn_reply_fence(&self, session: &str, thread: &str, handle: &AppServerHandle) -> Option<TurnReplyFence> {
        let status = {
            let runtimes = self.runtimes.lock().ok()?;
            let runtime = runtimes.get(session)?;
            if runtime.handle.connection_identity() != handle.connection_identity() { return None; }
            runtime.status.clone()
        };
        let revision = {
            let current = status.lock().ok()?;
            if !current.connected || current.thread_id != thread { return None; }
            current.work.revision
        };
        Some(TurnReplyFence { status, revision })
    }

    pub fn note_active_turn(
        &self,
        cutex_session_id: &str,
        active_turn_id: Option<String>,
    ) -> anyhow::Result<()> {
        let status = {
            let runtimes = self
                .runtimes
                .lock()
                .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?;
            runtimes
                .get(cutex_session_id)
                .map(|runtime| runtime.status.clone())
                .with_context(|| {
                    format!("app-server runtime is not connected: {cutex_session_id}")
                })?
        };
        let mut status = status
            .lock()
            .map_err(|_| anyhow::anyhow!("app-server runtime status lock was poisoned"))?;
        if let Some(turn) = active_turn_id.as_deref() {
            if status.work.ended(turn) { return Ok(()); }
            if status.active_turn_id.as_deref() != Some(turn) { status.work.begin(false); }
        } else {
            let prior = status.active_turn_id.clone();
            status.work.finish(prior.as_deref(), false);
        }
        status.active_turn_id = active_turn_id;
        status.active_turn_observed_at = Some(Utc::now().to_rfc3339());
        status.mask_disconnected_turn();
        Ok(())
    }

    pub fn start_agent_bus_bridge(
        &self,
        cutex_session_id: &str,
        bus: Arc<dyn RuntimeAgentBus>,
        options: AppServerAgentBusBridgeOptions,
    ) -> anyhow::Result<AppServerAgentBusBridgeStatus> {
        let runtime_status = self
            .status(cutex_session_id)?
            .with_context(|| format!("app-server runtime is not connected: {cutex_session_id}"))?;
        if !runtime_status.connected {
            anyhow::bail!("app-server runtime is disconnected: {cutex_session_id}");
        }
        if options.thread_id != runtime_status.thread_id {
            anyhow::bail!(
                "agent-bus bridge threadId {} does not match managed thread {}",
                options.thread_id,
                runtime_status.thread_id
            );
        }
        {
            let mut runtimes = self
                .runtimes
                .lock()
                .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?;
            let runtime = runtimes.get_mut(cutex_session_id).with_context(|| {
                format!("app-server runtime is not connected: {cutex_session_id}")
            })?;
            if runtime.agent_bus_bridge.is_some() || runtime.agent_bus_bridge_starting {
                anyhow::bail!("agent-bus bridge is already running: {cutex_session_id}");
            }
            runtime.agent_bus_bridge_starting = true;
        }
        let bridge = match (|| {
            let (runtime_alive, endpoint) = {
                let runtimes = self
                    .runtimes
                    .lock()
                    .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?;
                runtimes
                    .get(cutex_session_id)
                    .map(|runtime| (runtime.runtime_alive.clone(), runtime.endpoint.clone()))
                    .with_context(|| {
                        format!("app-server runtime is not connected: {cutex_session_id}")
                    })?
            };
            AppServerAgentBusBridge::spawn_with_liveness(
                bus,
                Arc::new(AppServerControlSubmitter::new(endpoint)),
                options,
                runtime_alive,
            )
        })() {
            Ok(bridge) => bridge,
            Err(error) => {
                self.clear_agent_bus_bridge_reservation(cutex_session_id);
                return Err(error);
            }
        };
        let bridge_status = match bridge.status() {
            Ok(status) => status,
            Err(error) => {
                self.clear_agent_bus_bridge_reservation(cutex_session_id);
                return Err(error);
            }
        };
        let mut bridge = Some(bridge);
        let insertion = {
            let mut runtimes = self
                .runtimes
                .lock()
                .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?;
            match runtimes.get_mut(cutex_session_id) {
                Some(runtime) => {
                    runtime.agent_bus_bridge_starting = false;
                    if runtime.agent_bus_bridge.is_some() {
                        Err(anyhow::anyhow!(
                            "agent-bus bridge is already running: {cutex_session_id}"
                        ))
                    } else {
                        let connected = runtime
                            .status
                            .lock()
                            .map_err(|_| {
                                anyhow::anyhow!("app-server runtime status lock was poisoned")
                            })?
                            .connected
                            && runtime.runtime_alive.load(Ordering::Acquire);
                        if !connected {
                            Err(anyhow::anyhow!(
                                "app-server runtime disconnected while starting agent-bus bridge: {cutex_session_id}"
                            ))
                        } else {
                            runtime.agent_bus_bridge = bridge.take();
                            Ok(())
                        }
                    }
                }
                None => Err(anyhow::anyhow!(
                    "app-server runtime disconnected while starting agent-bus bridge: {cutex_session_id}"
                )),
            }
        };
        if let Err(error) = insertion {
            if let Some(bridge) = bridge {
                let _ = bridge.shutdown();
            }
            return Err(error);
        }
        Ok(bridge_status)
    }

    pub fn refresh_agent_bus_registration(
        &self,
        cutex_session_id: &str,
    ) -> anyhow::Result<Option<AppServerAgentBusBridgeStatus>> {
        let refresh = {
            let runtimes = self
                .runtimes
                .lock()
                .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?;
            let runtime = runtimes
                .get(cutex_session_id)
                .with_context(|| format!("app-server runtime is not connected: {cutex_session_id}"))?;
            runtime
                .agent_bus_bridge
                .as_ref()
                .map(AppServerAgentBusBridge::registration_refresh)
        };
        // Never under the manager lock: the bus's register handler holds its
        // state lock and may read this manager (endpointChanged event), so the
        // two wait on each other until the client's 120 s read timeout, with
        // every bus request stalled behind the state lock (EVA 2026-11-04).
        refresh.map(|refresh| refresh.run()).transpose()
    }

    pub fn agent_bus_bridge_status(
        &self,
        cutex_session_id: &str,
    ) -> anyhow::Result<Option<AppServerAgentBusBridgeStatus>> {
        let runtimes = self
            .runtimes
            .lock()
            .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?;
        let runtime = runtimes
            .get(cutex_session_id)
            .with_context(|| format!("app-server runtime is not connected: {cutex_session_id}"))?;
        runtime
            .agent_bus_bridge
            .as_ref()
            .map(AppServerAgentBusBridge::status)
            .transpose()
    }

    fn clear_agent_bus_bridge_reservation(&self, cutex_session_id: &str) {
        if let Ok(mut runtimes) = self.runtimes.lock() {
            if let Some(runtime) = runtimes.get_mut(cutex_session_id) {
                runtime.agent_bus_bridge_starting = false;
            }
        }
    }

    /// Retry an observer's missing registration without replacing its native
    /// connection. A live bridge owns its heartbeat retry; a stopped bridge can
    /// be replaced. Startup failure deliberately leaves the native stream alive.
    pub fn ensure_agent_bus_bridge(
        &self,
        cutex_session_id: &str,
        bus: Arc<dyn RuntimeAgentBus>,
        options: AppServerAgentBusBridgeOptions,
    ) -> anyhow::Result<AppServerAgentBusBridgeStatus> {
        if let Some(status) = self.agent_bus_status(cutex_session_id)? {
            anyhow::ensure!(status.thread_id == options.thread_id
                && status.runtime_agent_id == options.registration.id,
                "observer bridge identity does not match the requested runtime");
            if status.running {
                return Ok(status);
            }
            self.stop_agent_bus_bridge(cutex_session_id)?;
        }
        self.start_agent_bus_bridge(cutex_session_id, bus, options)
    }

    pub fn agent_bus_status(
        &self,
        cutex_session_id: &str,
    ) -> anyhow::Result<Option<AppServerAgentBusBridgeStatus>> {
        let runtimes = self
            .runtimes
            .lock()
            .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?;
        runtimes
            .get(cutex_session_id)
            .and_then(|runtime| runtime.agent_bus_bridge.as_ref())
            .map(AppServerAgentBusBridge::status)
            .transpose()
    }

    pub fn stop_agent_bus_bridge(&self, cutex_session_id: &str) -> anyhow::Result<bool> {
        let bridge = {
            let mut runtimes = self
                .runtimes
                .lock()
                .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?;
            let Some(runtime) = runtimes.get_mut(cutex_session_id) else {
                return Ok(false);
            };
            if runtime.agent_bus_bridge_starting {
                anyhow::bail!("agent-bus bridge is still starting: {cutex_session_id}");
            }
            runtime.agent_bus_bridge.take()
        };
        let Some(bridge) = bridge else {
            return Ok(false);
        };
        bridge.shutdown()?;
        Ok(true)
    }

    pub fn disconnect(&self, cutex_session_id: &str) -> anyhow::Result<bool> {
        let runtime = self
            .runtimes
            .lock()
            .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?
            .remove(cutex_session_id);
        let Some(runtime) = runtime else {
            return Ok(false);
        };
        stop_managed_runtime(runtime)?;
        Ok(true)
    }

    pub fn disconnect_all(&self) -> anyhow::Result<()> {
        let runtimes = {
            let mut entries = self
                .runtimes
                .lock()
                .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?;
            entries
                .drain()
                .map(|(_, runtime)| runtime)
                .collect::<Vec<_>>()
        };
        for runtime in runtimes {
            stop_managed_runtime(runtime)?;
        }
        Ok(())
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    fn connect_endpoint(
        &self,
        cutex_session_id: &str,
        endpoint: AppServerEndpoint,
        diagnostic_journal_path: String,
        schema: AppServerSchemaIdentity,
        bootstrap: ThreadBootstrap,
        runtime_generation: u64,
        runtime_backend: &str,
        launched_profile: Option<String>,
    ) -> anyhow::Result<AppServerRuntimeBootstrapResult> {
        self.connect_endpoint_with_profile(
            cutex_session_id,
            endpoint,
            diagnostic_journal_path,
            schema,
            bootstrap,
            runtime_generation,
            runtime_backend,
            launched_profile,
            None,
            None,
            None,
        )
    }

    /// `launched_profile_id` is the identity; a binding written before r218
    /// has only the name, which is mapped to the current profile id once here.
    #[allow(clippy::too_many_arguments)]
    fn connect_endpoint_with_profile(
        &self,
        cutex_session_id: &str,
        endpoint: AppServerEndpoint,
        diagnostic_journal_path: String,
        schema: AppServerSchemaIdentity,
        bootstrap: ThreadBootstrap,
        runtime_generation: u64,
        runtime_backend: &str,
        launched_profile: Option<String>,
        launched_profile_id: Option<String>,
        startup_deadline: Option<Instant>,
        claude_account_id: Option<String>,
    ) -> anyhow::Result<AppServerRuntimeBootstrapResult> {
        let launched_profile_id = launched_profile_id
            .filter(|id| !id.trim().is_empty())
            .or_else(|| launched_profile.as_deref().and_then(crate::profiles::identity::id_for_name));
        if cutex_session_id.trim().is_empty() {
            anyhow::bail!("cutex_session_id must not be empty");
        }
        if matches!(&bootstrap, ThreadBootstrap::Resume(resume) if resume.thread_id.trim().is_empty())
        {
            anyhow::bail!("threadId must not be empty");
        }
        let stale_runtime = {
            let mut runtimes = self
                .runtimes
                .lock()
                .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?;
            let connected = runtimes
                .get(cutex_session_id)
                .map(|runtime| {
                    runtime
                        .status
                        .lock()
                        .map(|status| {
                            status.connected && runtime.runtime_alive.load(Ordering::Acquire)
                                && runtime.handle.disconnect_reason().is_none()
                        })
                        .map_err(|_| anyhow::anyhow!("app-server runtime status lock was poisoned"))
                })
                .transpose()?;
            match connected {
                Some(true) => {
                    anyhow::bail!("app-server runtime is already connected: {cutex_session_id}")
                }
                Some(false) => runtimes.remove(cutex_session_id),
                None => None,
            }
        };
        if let Some(runtime) = stale_runtime {
            stop_managed_runtime(runtime)?;
        }

        let mut options = AppServerClientOptions::new(endpoint.clone());
        options.startup_deadline = startup_deadline;
        let memory_directory=crate::memory::store::history::adapter::owned_scope_dir(
            super::single_writer::owner_role(), cutex_session_id);
        if let Some(dir)=&memory_directory {
            options.extra_capabilities.insert("cutexMemoryWriteV1".into(), serde_json::json!({"directory":dir,"pauseOnRewind":true}));
        }
        // The ACP adapters (DSH, Kimi Code) relay asks to Management clients.
        if matches!(runtime_backend, "dsh" | "kimi" | "antigravity") {
            options.extra_capabilities.insert("dshInteractiveApprovals".to_string(), Value::Bool(true));
        }
        if runtime_backend == "claude_subscription" {
            // Management relays Claude approvals and AskUserQuestion to its
            // clients (server-request-responses), like Codex server requests;
            // without this the adapter only asks an attached TUI.
            options
                .extra_capabilities
                .insert("claudeInteractiveApprovals".to_string(), Value::Bool(true));
            claude_observer_notifications(&mut options);
        }
        // Registered before connecting: an owner adopting meanwhile hands
        // over rather than taking every event (`single_writer`).
        let mut ownership = self
            .event_sink
            .event_ledger()
            .map(|ledger| ledger.open(cutex_session_id, runtime_generation));
        let debug_startup = startup_deadline.is_some()
            && crate::config::env::var_os("CUTEX_DEBUG_CREATE_TIMING").is_some_and(|value| value == "1");
        let phase_start = Instant::now();
        let client = AppServerClient::connect(options)?;
        if debug_startup {
            eprintln!("[native-startup] connect+initialize: {}ms", phase_start.elapsed().as_millis());
        }
        let initialize_response = client.initialize_response().clone();
        let memory_peer=crate::memory::store::history::rewind::Peer::register(
            memory_directory.as_deref(),initialize_response["memoryWriteBarrierV1"]==true)?;
        let full_text_item_terminal = initialize_response.get("fullTextItemTerminal") == Some(&Value::Bool(true));
        if let Some(ownership) = ownership.as_mut() {
            ownership.set_full_text_item_terminal(full_text_item_terminal);
        }
        crate::launch::stock::validate_ingress_capability(
            crate::launch::stock::schema_has_external_input(&schema.version, &schema.sha256),
            &initialize_response,
        )?;
        let handle = client.handle();
        let startup_handle = handle.clone().with_startup_deadline(startup_deadline);
        let commands = AppServerCommands::new(startup_handle.clone());
        let (memory_snapshot, historical_resume) = match &bootstrap {
            ThreadBootstrap::Resume(p) => (p.launch_augmentation.as_ref().and_then(|a| a.memory.as_ref()).and_then(|m| m.index_snapshot.clone()), true),
            ThreadBootstrap::Start(p) => (p.launch_augmentation.as_ref().and_then(|a| a.memory.as_ref()).and_then(|m| m.index_snapshot.clone()), false),
        };
        let mut bootstrap = resolve_bootstrap_launch_augmentation(&startup_handle, bootstrap);
        // Native can restore the model on resume but drops the service tier.
        // Recheck the account policy when attaching to the owned thread too.
        let ultrafast_policy = if launched_profile_id.is_some() {
            crate::agent_management::profile_scope::session_ultrafast(cutex_session_id, launched_profile_id.as_deref())?
                .filter(|policy| policy.policy == crate::agent_management::profile_scope::UltrafastPolicy::Always)
        } else {
            None
        };
        use super::ultrafast::Availability;
        use crate::agent_management::profile_scope::UltrafastFailure;
        let native_tiers = matches!(runtime_backend, "host" | "host_foreground" | "docker");
        let mut ultrafast_availability = Availability::Unknown;
        let mut tier_model = None;
        let mut preferred_tier = None;
        if ultrafast_policy.is_some() && native_tiers {
            let record = crate::session::store::shared_session_row(cutex_session_id)?;
            let live = match &bootstrap {
                ThreadBootstrap::Resume(params) => super::live_settings::runtime_selection(
                    cutex_session_id, &params.thread_id, runtime_generation,
                ),
                ThreadBootstrap::Start(_) => None,
            };
            let (model, tier) = match &mut bootstrap {
                ThreadBootstrap::Resume(params) => (params.model.as_deref(), &mut params.service_tier),
                ThreadBootstrap::Start(params) => (params.model.as_deref(), &mut params.service_tier),
            };
            let model = model.or_else(|| live.as_ref()?.get("model")?.as_str())
                .or_else(|| record.as_ref()?.model_defaults.as_deref());
            tier_model = model.map(str::to_owned);
            preferred_tier = tier.as_ref().and_then(|tier| tier.as_deref())
                .or_else(|| live.as_ref()?.get("serviceTier")?.as_str())
                .or_else(|| record.as_ref()?.service_tier.as_deref())
                .map(str::to_owned);
            if tier.is_none() && preferred_tier.is_some() {
                *tier = Some(preferred_tier.clone());
            }
            ultrafast_availability = model.map_or(Availability::Unknown, |model| {
                super::ultrafast::supports(&startup_handle, model, None)
            });
            super::ultrafast::apply_tier(tier, ultrafast_availability);
        }
        let developer_instructions = match &bootstrap {
            ThreadBootstrap::Resume(params) => params.developer_instructions.clone(),
            ThreadBootstrap::Start(params) => params.developer_instructions.clone(),
        };
        let phase_start = Instant::now();
        let (mut thread_response, expected_thread_id, settings_source) = match bootstrap {
            ThreadBootstrap::Resume(resume) => {
                let expected = resume.thread_id.clone();
                (
                    commands.thread_resume(&resume)?,
                    Some(expected),
                    "thread/resume",
                )
            }
            ThreadBootstrap::Start(start) => (commands.thread_start(&start)?, None, "thread/start"),
        };
        if debug_startup {
            eprintln!("[native-startup] {settings_source}: {}ms", phase_start.elapsed().as_millis());
        }
        let response_thread_id = thread_response
            .pointer("/thread/id")
            .and_then(Value::as_str)
            .context("thread bootstrap response omitted thread.id")?
            .to_string();
        if let Some(expected_thread_id) = expected_thread_id {
            if response_thread_id != expected_thread_id {
                anyhow::bail!(
                    "thread/resume returned {response_thread_id}, expected {expected_thread_id}"
                );
            }
        }
        if let Some(policy) = ultrafast_policy {
            let failure = if !native_tiers {
                Some(UltrafastFailure::Unavailable)
            } else if ultrafast_availability == Availability::Supported
                && thread_response["serviceTier"] == "ultrafast"
                && thread_response["model"].as_str() == tier_model.as_deref()
            {
                None
            } else {
                let availability = thread_response["model"].as_str().map_or(Availability::Unknown, |actual| {
                    super::ultrafast::supports(&startup_handle, actual, Some(&response_thread_id))
                });
                let current_tier = thread_response["serviceTier"].as_str();
                let changes_tier = matches!((availability, current_tier),
                    (Availability::Supported, _) | (Availability::Unsupported, Some("ultrafast")));
                let current = if changes_tier {
                    crate::session::store::shared_session_row(cutex_session_id)?
                } else {
                    None
                };
                if !changes_tier || current.as_ref().is_some_and(|record| {
                    record.runtime_generation == runtime_generation
                        && record.app_server_thread_id() == Some(response_thread_id.as_str())
                }) {
                    super::ultrafast::reconcile(
                        &startup_handle, &mut thread_response, &response_thread_id,
                        availability, preferred_tier.as_deref(),
                    )
                } else {
                    Some(UltrafastFailure::UpdateUnconfirmed)
                }
            };
            if let Some(outcome) = policy.outcome_with_failure(failure) {
                crate::agent_management::profile_scope::observe_launch(cutex_session_id, runtime_generation, outcome);
            }
        }
        if runtime_backend=="host" {
            if let Some(record)=crate::session::store::shared_session_row(cutex_session_id)? {
                crate::personal_assistants::write_check::verify_loaded_native_hook(&record,&response_thread_id,&startup_handle)?;
            }
        }
        if let Some(snapshot) = memory_snapshot.filter(|snapshot| developer_instructions.as_ref().is_some_and(|text| text.contains(&snapshot.path))) {
            let deferred = historical_resume && thread_response.pointer("/thread/turns").and_then(Value::as_array).is_none_or(|turns| !turns.is_empty());
            crate::memory::idle_note::launched(cutex_session_id, Some(snapshot), deferred);
        }
        crate::memory::idle_note::transport::install(&handle, cutex_session_id, &response_thread_id, runtime_generation);

        // r274.2 item 4: a runtime that outlived a management restart keeps
        // running its turn. Recover that turn's identity here, before the
        // event worker starts, or the runtime status, admission, delivery and
        // the input ledger take the agent for idle until it ends.
        let mut work = super::work_state::WorkEvidence::bootstrap(&thread_response);
        let active_turn_id = recover_active_turn(&thread_response, &response_thread_id, &mut work, &mut |method: &str, params: Value| {
            handle.request_with_timeout(method, params, ACTIVE_TURN_READ_TIMEOUT).map_err(|error| error.to_string())
        });
        if let Some(turn) = active_turn_id.clone() {
            crate::management::v2::admission::turn_started(cutex_session_id);
            if let Ok(store) = crate::asks::store::AskStore::open_default() {
                let _ = store.inspect(|state| crate::management::v2::admission::restore_lease_turn(cutex_session_id, &turn, state));
            }
            if crate::management::v2::agent_bus_state::agent_bus_message_repository()
                .and_then(|repository| repository.admission_started_turn(cutex_session_id, &turn))
                .unwrap_or(false)
            {
                crate::management::v2::admission::note_turn(cutex_session_id, "delivery", None);
            }
        }
        let bootstrap_observed_at = Utc::now().to_rfc3339();
        crate::agent_bus::busy_delivery::record(cutex_session_id, &response_thread_id, runtime_generation, &initialize_response);
        // Q21: the Agent Bus judges managed services by the live permissions.
        crate::app_server::live_settings::record(
            cutex_session_id,
            &response_thread_id,
            runtime_generation,
            &thread_settings_from_resume_response(&thread_response),
        );
        let status = Arc::new(Mutex::new(AppServerManagedRuntimeStatus {
            claude_diagnostics: runtime_backend.starts_with("claude").then(||
                thread_response.get("claudeRuntimeDiagnostics")
                    .and_then(super::claude_diagnostics::ClaudeDiagnostics::from_wire)).flatten(),
            background_work: Default::default(),
            cutex_session_id: cutex_session_id.to_string(),
            thread_id: response_thread_id.clone(),
            runtime_generation,
            connected: true,
            active_turn_id,
            active_turn_observed_at: Some(bootstrap_observed_at.clone()),
            thread_status: thread_response.pointer("/thread/status").cloned(),
            thread_status_observed_at: Some(bootstrap_observed_at.clone()),
            thread_settings: Some(thread_settings_from_resume_response(&thread_response)),
            thread_settings_source: Some(settings_source.to_string()),
            thread_settings_complete: false,
            thread_settings_observed_at: Some(bootstrap_observed_at.clone()),
            runtime_workspace_roots: thread_response.get("runtimeWorkspaceRoots").cloned(),
            instruction_sources: thread_response.get("instructionSources").cloned(),
            resume_snapshot_observed_at: Some(bootstrap_observed_at),
            work,
            event_method_counts: HashMap::new(),
            same_service_context_v1: initialize_response["sameServiceContextVersion"].as_u64() == Some(1),
            initialized_user_agent: initialize_response
                .get("userAgent")
                .and_then(Value::as_str)
                .map(str::to_string),
            last_event_at: None,
            last_error: None,
        }));
        let event_context = AppServerRuntimeEventContext {
            cutex_session_id: cutex_session_id.to_string(),
            thread_id: response_thread_id.clone(),
            runtime_generation,
            runtime_backend: runtime_backend.to_string(),
            claude_account_id,
            full_text_item_terminal,
            usage: crate::management::v2::usage::UsageRuntimeContext::capture(
                cutex_session_id, &response_thread_id, runtime_generation,
                launched_profile_id.as_deref(), &thread_settings_from_resume_response(&thread_response),
            ),
            launched_profile,
            launched_profile_id,
            schema: schema.clone(),
        };
        let mut journal_options = DiagnosticJournalOptions::new(diagnostic_journal_path.into());
        journal_options.event_blob_owner = Some((cutex_session_id.to_string(), response_thread_id.clone()));
        // Neither private stock nor U+S6 speaks the legacy K business ingress.
        let supports_cutex_ingress = !crate::launch::stock::is_private_native_schema(&schema.sha256)
            && !crate::launch::stock::is_stock_schema_version(&schema.version);
        journal_options.schema = schema;
        let journal = DiagnosticJournal::new(journal_options)?;
        let (stop_tx, stop_rx) = mpsc::sync_channel(1);
        let runtime_alive = Arc::new(AtomicBool::new(true));
        let worker_runtime_alive = runtime_alive.clone();
        let worker_status = status.clone();
        let event_sink = self.event_sink.clone();
        // Subscribed: the thread bootstrap answered and no event of this
        // connection has been handled yet.
        if let Some(ownership) = ownership.as_mut() {
            ownership.activate();
        }
        let worker = thread::spawn(move || {
            let _memory_peer=memory_peer;
            if let Err(error) = super::background_work::attach(client.handle(), worker_status.clone(), event_context.clone(), event_sink.clone()) {
                mark_error(&worker_status, format!("background inventory observer: {error:#}"));
            }
            run_event_worker(
                client,
                stop_rx,
                worker_status,
                journal,
                event_sink,
                event_context,
                worker_runtime_alive,
                ownership,
                memory_directory,
            )
        });
        let runtime = ManagedRuntime {
            developer_instructions,
            supports_owner_carries: initialize_response.get("ownerInputCarries").and_then(Value::as_u64) == Some(1),
            supports_owner_input_batch: initialize_response.get("ownerInputBatch").and_then(Value::as_u64) == Some(1),
            supports_owner_carry_return: initialize_response.get("ownerCarryReturn").and_then(Value::as_u64) == Some(1),
            supports_cutex_ingress,
            endpoint,
            handle,
            status,
            stop_tx,
            worker: Some(worker),
            agent_bus_bridge: None,
            agent_bus_bridge_starting: false,
            runtime_alive,
        };

        let mut runtimes = self
            .runtimes
            .lock()
            .map_err(|_| anyhow::anyhow!("app-server runtime manager lock was poisoned"))?;
        if runtimes.contains_key(cutex_session_id) {
            drop(runtimes);
            stop_managed_runtime(runtime)?;
            anyhow::bail!("app-server runtime connected concurrently: {cutex_session_id}");
        }
        runtimes.insert(cutex_session_id.to_string(), runtime);
        Ok(AppServerRuntimeBootstrapResult {
            initialize_response,
            thread_response,
            thread_id: response_thread_id,
        })
    }
}

struct ManagedRuntime {
    developer_instructions: Option<String>,
    supports_owner_carries: bool,
    supports_owner_input_batch: bool,
    supports_owner_carry_return: bool,
    supports_cutex_ingress: bool,
    endpoint: AppServerEndpoint,
    handle: AppServerHandle,
    status: Arc<Mutex<AppServerManagedRuntimeStatus>>,
    stop_tx: mpsc::SyncSender<()>,
    worker: Option<JoinHandle<()>>,
    agent_bus_bridge: Option<AppServerAgentBusBridge>,
    agent_bus_bridge_starting: bool,
    runtime_alive: Arc<AtomicBool>,
}

fn stop_managed_runtime(mut runtime: ManagedRuntime) -> anyhow::Result<()> {
    #[cfg(feature = "stock-launch-test-hook")]
    super::private_restart_phase("manager.bridge_shutdown.begin");
    runtime.runtime_alive.store(false, Ordering::Release);
    let bridge_result = runtime
        .agent_bus_bridge
        .take()
        .map(AppServerAgentBusBridge::shutdown)
        .transpose();
    #[cfg(feature = "stock-launch-test-hook")]
    super::private_restart_phase("manager.bridge_shutdown.end");
    let _ = runtime.stop_tx.try_send(());
    #[cfg(feature = "stock-launch-test-hook")]
    super::private_restart_phase("manager.handle_shutdown.begin");
    let _ = runtime.handle.shutdown();
    #[cfg(feature = "stock-launch-test-hook")]
    super::private_restart_phase("manager.event_join.begin");
    let worker_result = if let Some(worker) = runtime.worker.take() {
        checked_operation!(ThreadWait, worker
            .join())
            .map_err(|_| anyhow::anyhow!("app-server event worker panicked"))
    } else {
        Ok(())
    };
    #[cfg(feature = "stock-launch-test-hook")]
    super::private_restart_phase("manager.event_join.end");
    bridge_result?;
    worker_result
}

#[allow(clippy::too_many_arguments)]
fn run_event_worker(
    client: AppServerClient,
    stop_rx: mpsc::Receiver<()>,
    status: Arc<Mutex<AppServerManagedRuntimeStatus>>,
    journal: DiagnosticJournal,
    event_sink: Arc<dyn AppServerRuntimeEventSink>,
    event_context: AppServerRuntimeEventContext,
    runtime_alive: Arc<AtomicBool>,
    // Dropped when the worker ends: releases this connection's lease or
    // writer registration.
    mut ownership: Option<super::single_writer::ConnectionOwnership>,
    memory_directory: Option<std::path::PathBuf>,
) {
    let origin = client.handle();
    if event_context.full_text_item_terminal {
        if let Err(error) = event_sink.handle_live_connection_boundary(&event_context) {
            mark_error(&status, format!("failed to invalidate live connection boundary: {error:#}"));
        }
    }
    // An event pulled while merging a delta backlog, handled next.
    let mut carried: Option<AppServerEvent> = None;
    let mut deferred_diagnostics: Vec<(AppServerEvent, usize)> = Vec::new();
    let mut deferred_bytes: usize = 0;
    // A bound turn whose turn/completed was lost (r274 S18, turn_stall.rs).
    let mut stall = super::turn_stall::Watch::new(&event_context);
    let mut memory_touched=false;
    loop {
        if stop_rx.try_recv().is_ok() {
            mark_disconnected(&status, "runtime manager disconnected the client");
            break;
        }
        if carried.is_none() {
            // A synthesized turn/completed takes the native event's path.
            carried = stall.poll(&status, &origin);
        }
        deferred_diagnostics.retain(|(event, bytes)| {
            if event_context.full_text_item_terminal && crate::management::v2::native_events::is_live_text_delta(event) {
                deferred_bytes = deferred_bytes.saturating_sub(*bytes);
                return false;
            }
            if event_sink.should_defer_journal_event(&event_context, event, &origin) {
                return true;
            }
            deferred_bytes = deferred_bytes.saturating_sub(*bytes);
            if event_sink.should_journal_event(&event_context, event, &origin) {
                if let Some(inbound) = event_as_inbound(event) {
                    if let Err(error) = journal.append(&inbound) {
                        mark_error(&status, format!(
                            "failed to append deferred app-server diagnostic event: {error:#}"
                        ));
                    }
                }
            }
            false
        });
        let received = match carried.take() {
            Some(event) => Ok(Some(event)),
            None => {
                // Native events and actor shutdown wake the receiver directly.
                // Keep the short cadence for handoffs, deferred journal work,
                // active turns and outstanding stall probes.
                let timeout = if deferred_diagnostics.is_empty()
                    && ownership.as_ref().is_none_or(|owner| !owner.needs_handoff_poll())
                    && runtime_alive.load(Ordering::Acquire)
                {
                    stall.receive_timeout(EVENT_POLL_INTERVAL, Instant::now())
                } else {
                    EVENT_POLL_INTERVAL
                };
                client.recv_event_timeout(timeout)
            }
        };
        match received {
            Ok(Some(mut event)) => {
                // Realtime signalling is connection-local, even for an unknown
                // call. Never offer it to replay, journal, history or plugins.
                if crate::management::v2::voice::consume(&event_context, &event) {
                    if let AppServerEvent::ServerRequest(request) = &event {
                        // Unknown future requests must settle without echoing
                        // method names, SDP or any other signalling payload.
                        if origin.respond_error(request.id.clone(), -32601, "Method not found", None).is_err() {
                            mark_error(&status, "failed to reject unsupported realtime request".into());
                        }
                    }
                    mark_event_received(&status);
                    continue;
                }
                if matches!(&event, AppServerEvent::ServerRequest(_))
                    && crate::memory::store::history::adapter::dispatch(&event, &event_context,
                        status.lock().ok().and_then(|s|s.active_turn_id.clone()), &origin, memory_directory.as_deref()) {
                    memory_touched=true;
                    continue;
                }
                if let AppServerEvent::Notification(notification) = &event {
                    if memory_touched && notification.method=="turn/completed" {
                        if let (Some(dir),Some(p))=(memory_directory.as_deref(),notification.params.as_ref()) {
                            if p["threadId"]==event_context.thread_id {
                                if let Some(turn)=p["turn"]["id"].as_str() {
                                    crate::memory::store::history::adapter::completed(dir,&event_context,turn);
                                    memory_touched=false;
                                }
                            }
                        }
                    }
                    if notification.method == super::acp_retry::METHOD {
                        let Some(notice) = super::acp_retry::notification(
                            notification,
                            &event_context.runtime_backend,
                            &event_context.thread_id,
                        ) else {
                            continue;
                        };
                        event = AppServerEvent::Notification(notice);
                    }
                }
                let split_after = ownership
                    .as_ref()
                    .and_then(super::single_writer::ConnectionOwnership::split_after);
                carried = super::delta_coalesce::coalesce_ready_until(&mut event, split_after, || {
                    client.recv_event_timeout(Duration::ZERO).ok().flatten()
                });
                update_runtime_status_from_event(&status, &event);
                stall.observe(&event);
                let owned = ownership.as_mut().is_none_or(|ownership| ownership.handles(&event));
                if owned { origin.observe_request_hook(&event); }
                replay_taken_over_events(
                    ownership.as_mut(),
                    &journal,
                    &event_sink,
                    &event_context,
                    &origin,
                    &status,
                );
                if consume_claude_diagnostics(&status, &event_context, &event) {
                    continue;
                }
                if event_context.full_text_item_terminal && crate::management::v2::native_events::is_live_text_delta(&event) {
                    // Classification above still advances lease/emission-time
                    // bookkeeping. Live payloads never enter diagnostic/deferred
                    // journals, retained takeover data, or the durable sink.
                    if let Err(error) = event_sink.handle_live_event_from_connection(
                        &event_context, &event, &origin,
                    ) {
                        mark_error(&status, format!("failed to handle live native event: {error:#}"));
                    }
                    mark_event_received(&status);
                    continue;
                }
                if !owned {
                    // Another process journals this event: in-memory status
                    // only (above), no diagnostics or durable effects.
                    mark_event_received(&status);
                    let disconnected = match &event {
                        AppServerEvent::Disconnected { reason } => {
                            runtime_alive.store(false, Ordering::Release);
                            mark_disconnected(&status, reason);
                            true
                        }
                        _ => false,
                    };
                    if let Err(error) =
                        event_sink.handle_unowned_event(&event_context, &event, &origin)
                    {
                        mark_error(&status, format!("failed to handle app-server event: {error:#}"));
                    }
                    if disconnected {
                        break;
                    }
                    continue;
                }
                if !event_sink.should_defer_journal_event(&event_context, &event, &origin)
                    && event_sink.should_journal_event(&event_context, &event, &origin)
                {
                    if let Err(error) = normalize_bound_event(&event_context, &mut event) {
                        runtime_alive.store(false, Ordering::Release);
                        let reason = format!("failed to durably store native event media: {error:#}");
                        mark_disconnected(&status, &reason);
                        let _ = event_sink.handle_event_from_connection(&event_context,
                            &AppServerEvent::Disconnected { reason }, &origin);
                        break;
                    }
                }
                if event_sink.should_defer_journal_event(&event_context, &event, &origin) {
                    let bytes = event_raw(&event)
                        .map(crate::management::v2::event_blobs::encoded_len)
                        .unwrap_or(0);
                    // Diagnostics were already best effort and bounded on disk.
                    // Never spill undecidable raw data to disk on overflow.
                    if deferred_diagnostics.len() < 512
                        && deferred_bytes.saturating_add(bytes) <= 8 * 1024 * 1024
                    {
                        deferred_bytes += bytes;
                        deferred_diagnostics.push((event.clone(), bytes));
                    } else {
                        mark_error(&status,
                            "ephemeral diagnostic deferral capacity exceeded; omitted diagnostic record".to_owned());
                    }
                } else if let Some(inbound) = event_as_inbound(&event)
                    .filter(|_| event_sink.should_journal_event(&event_context, &event, &origin))
                {
                    if let Err(error) = journal.append(&inbound) {
                        mark_error(
                            &status,
                            format!("failed to append app-server diagnostic event: {error:#}"),
                        );
                    }
                }
                mark_event_received(&status);
                let disconnected_reason = match &event {
                    AppServerEvent::Disconnected { reason } => {
                        // Publish the transport loss before invoking any
                        // durable sink side effects. An online request racing
                        // this event must enter persisted-binding recovery.
                        runtime_alive.store(false, Ordering::Release);
                        mark_disconnected(&status, reason);
                        Some(reason)
                    }
                    _ => None,
                };
                #[cfg(feature = "stock-launch-test-hook")]
                super::private_restart_phase("event.sink.begin");
                if let Err(error) = event_sink
                    .handle_event_from_connection(&event_context, &event, &origin)
                {
                    let reason = format!("failed to durably handle app-server event: {error:#}");
                    mark_disconnected(&status, &reason);
                    break;
                }
                #[cfg(feature = "stock-launch-test-hook")]
                super::private_restart_phase("event.sink.end");
                if disconnected_reason.is_some() {
                    break;
                }
            }
            Ok(None) => {
                if let Some(ownership) = ownership.as_mut() {
                    ownership.poll();
                }
                replay_taken_over_events(
                    ownership.as_mut(),
                    &journal,
                    &event_sink,
                    &event_context,
                    &origin,
                    &status,
                );
            }
            Err(error) => {
                let reason = error.to_string();
                runtime_alive.store(false, Ordering::Release);
                mark_disconnected(&status, &reason);
                let event = AppServerEvent::Disconnected { reason };
                let handled = if ownership.as_mut().is_none_or(|ownership| ownership.handles(&event)) {
                    event_sink.handle_event_from_connection(&event_context, &event, &origin)
                } else {
                    event_sink.handle_unowned_event(&event_context, &event, &origin)
                };
                if let Err(error) = handled {
                    mark_error(
                        &status,
                        format!("failed to durably handle app-server disconnect: {error:#}"),
                    );
                }
                break;
            }
        }
    }
    // Includes owned/unowned native Disconnected, actor failure and explicit
    // stop. This path never runs durable effects or waits for input admission.
    if event_context.full_text_item_terminal {
        if let Err(error) = event_sink.handle_live_connection_boundary(&event_context) {
            mark_error(&status, format!("failed to invalidate live connection boundary: {error:#}"));
        }
    }
    // Preserve definitely unrelated deferred diagnostics on shutdown too. A
    // failed fork whose id never arrived remains unclassifiable: emit bounded
    // count-only evidence rather than silently drop it or persist private text.
    let mut omitted_count = 0usize;
    let mut omitted_bytes = 0usize;
    for (event, bytes) in deferred_diagnostics {
        if event_context.full_text_item_terminal && crate::management::v2::native_events::is_live_text_delta(&event) { continue; }
        if event_sink.should_defer_journal_event(&event_context, &event, &origin) {
            omitted_count += 1;
            omitted_bytes += bytes;
        } else if event_sink.should_journal_event(&event_context, &event, &origin) {
            if let Some(inbound) = event_as_inbound(&event) {
                let _ = journal.append(&inbound);
            }
        }
    }
    if omitted_count > 0 {
        let params = serde_json::json!({
            "count": omitted_count,
            "bytes": omitted_bytes,
            "reason": "runtime closed before ephemeral fork identity resolved"
        });
        let method = "cutex/diagnostics/ephemeralOmitted".to_owned();
        let raw = serde_json::json!({"method":method,"params":params});
        let _ = journal.append(&InboundMessage::Notification(super::protocol::RpcNotification {
            method, params: Some(params), raw,
        }));
    }
    runtime_alive.store(false, Ordering::Release);
}

/// Journals the events of a range this connection took over from another
/// writer that the journal does not hold yet (`single_writer`), in stream
/// order and before the event at hand.
fn replay_taken_over_events(
    ownership: Option<&mut super::single_writer::ConnectionOwnership>,
    journal: &DiagnosticJournal,
    event_sink: &Arc<dyn AppServerRuntimeEventSink>,
    event_context: &AppServerRuntimeEventContext,
    origin: &AppServerHandle,
    status: &Arc<Mutex<AppServerManagedRuntimeStatus>>,
) {
    let Some(ownership) = ownership else {
        return;
    };
    for mut event in ownership.take_replay() {
        if matches!(&event, AppServerEvent::Notification(n) if n.method == super::claude_diagnostics::NATIVE_METHOD) {
            continue; // Connection-local state has already consumed this packet.
        }
        if event_context.full_text_item_terminal && crate::management::v2::native_events::is_live_text_delta(&event) { continue; }
        if !event_sink.should_defer_journal_event(event_context, &event, origin)
            && event_sink.should_journal_event(event_context, &event, origin)
        {
            if let Err(error) = normalize_bound_event(event_context, &mut event) {
                mark_error(status, format!("failed to store replay event media: {error:#}"));
                continue;
            }
        }
        if let Some(inbound) = event_as_inbound(&event)
            .filter(|_| event_sink.should_journal_event(event_context, &event, origin))
        {
            let _ = journal.append(&inbound);
        }
        if let Err(error) = event_sink.handle_event_from_connection(event_context, &event, origin) {
            mark_error(status, format!("failed to handle a taken-over app-server event: {error:#}"));
        }
    }
}

fn latest_bootstrap_turn(response: &Value) -> Option<&Value> {
    // Resume pages use descending order, while full history is chronological.
    response.pointer("/initialTurnsPage/data").and_then(Value::as_array)
        .and_then(|page| page.first())
        .or_else(|| response.pointer("/thread/turns")?.as_array()?.last())
}

fn active_turn_id_from_thread_response(response: &Value) -> Option<String> {
    if matches!(
        super::work_state::thread_kind(&response["thread"]["status"]),
        Some("idle" | "notLoaded" | "systemError")
    ) {
        return None;
    }
    latest_bootstrap_turn(response)
        .filter(|turn| turn["status"] == "inProgress")
        .and_then(|turn| turn.get("id"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// Bound on the one turn lookup of [`recover_active_turn`] (the connect
/// path waits on it).
const ACTIVE_TURN_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// The turn the runtime is running at (re)connect, from the runtime's own
/// facts (r274.2 item 4, host-a 11-03).
///
/// The bootstrap response names it when its turns include the in-progress
/// one (Codex `thread/resume` with turns, `initialTurnsPage`). The Claude
/// adapter's `thread/resume` has the thread status but no turns
/// (`protocol.py` `_thread_response`), and Codex has none with
/// `excludeTurns`; so when the thread status is `active` and no turn is
/// named, ONE `thread/turns/list` page (newest turn, no items) asks the
/// runtime which turn runs. Its newest turn counts only while
/// `inProgress`; an idle / not-loaded / unknown status, an unreadable page
/// or a newest turn that already ended recover nothing (no guess: the
/// stall check and lease reconcile keep their own rules).
fn recover_active_turn(
    response: &Value,
    thread_id: &str,
    work: &mut super::work_state::WorkEvidence,
    call: &mut dyn FnMut(&str, Value) -> Result<Value, String>,
) -> Option<String> {
    let kind = super::work_state::thread_kind(&response["thread"]["status"]);
    let bound = response["thread"]["id"] == thread_id;
    if let Some(turn) = active_turn_id_from_thread_response(response) {
        if bound && kind == Some("active") && !turn.is_empty() {
            work.confirm_recovery();
        }
        return Some(turn);
    }
    if kind == Some("systemError") && bound {
        // A thread error alone says nothing about execution. Use only the
        // latest terminal row actually supplied on this connection.
        if let Some(ended) = latest_bootstrap_turn(response)
            .filter(|t| matches!(t["status"].as_str(), Some("completed" | "failed" | "interrupted")))
            .and_then(|t| t["id"].as_str()).filter(|id| !id.is_empty())
        {
            work.finish(Some(ended), true);
        }
    }
    if kind != Some("active") {
        return None;
    }
    let page = match call(
        "thread/turns/list",
        serde_json::json!({"threadId": thread_id, "cursor": null, "limit": 1, "sortDirection": "desc", "itemsView": "notLoaded"}),
    ) {
        Ok(page) => page,
        Err(error) => {
            eprintln!("cutex: thread {thread_id} is active but its running turn could not be read on connect: {error}");
            return None;
        }
    };
    let newest = page.get("data").and_then(Value::as_array).and_then(|turns| turns.first())?;
    let id = newest["id"].as_str().filter(|id| !id.is_empty())?;
    if matches!(newest["status"].as_str(), Some("completed" | "failed" | "interrupted")) {
        work.finish(Some(id), true);
    }
    if bound && newest["status"] == "inProgress" {
        work.confirm_recovery();
    }
    (newest["status"] == "inProgress").then(|| id.to_owned())
}

fn thread_settings_from_resume_response(response: &Value) -> Value {
    let mut settings = serde_json::Map::new();
    for (source, target) in [
        ("model", "model"),
        ("modelProvider", "modelProvider"),
        ("serviceTier", "serviceTier"),
        ("cwd", "cwd"),
        ("approvalPolicy", "approvalPolicy"),
        ("approvalsReviewer", "approvalsReviewer"),
        ("sandbox", "sandboxPolicy"),
        ("activePermissionProfile", "activePermissionProfile"),
        ("reasoningEffort", "effort"),
        // The native restores a persisted Plan / Default mode on resume; without it the
        // snapshot reads as "no mode" and clients fall back to Default while the thread plans.
        ("collaborationMode", "collaborationMode"),
    ] {
        if let Some(value) = response.get(source) {
            settings.insert(target.to_string(), value.clone());
        }
    }
    Value::Object(settings)
}

fn consume_claude_diagnostics(
    status: &Arc<Mutex<AppServerManagedRuntimeStatus>>,
    context: &AppServerRuntimeEventContext,
    event: &AppServerEvent,
) -> bool {
    use super::claude_diagnostics::{ClaudeDiagnostics, NATIVE_METHOD};
    let AppServerEvent::Notification(notification) = event else { return false };
    if notification.method != NATIVE_METHOD {
        return false;
    }
    // Even malformed extensions stay out of the journal.
    if !context.runtime_backend.starts_with("claude") {
        return true;
    }
    let Some(diagnostics) = notification.params.as_ref()
        .filter(|p| p["threadId"].as_str() == Some(context.thread_id.as_str()))
        .and_then(|p| ClaudeDiagnostics::from_wire(&p["diagnostics"])) else { return true };
    if let Ok(mut state) = status.lock() {
        if state.connected && state.claude_diagnostics.as_ref() != Some(&diagnostics) {
            state.claude_diagnostics = Some(diagnostics.clone());
            drop(state);
            crate::management::v2::repository::publish_claude_diagnostics(context, diagnostics);
        }
    }
    true
}

#[cfg(test)]
pub(crate) fn observe_test_notification(
    status: &Arc<Mutex<AppServerManagedRuntimeStatus>>, method: &str, params: Value,
) {
    update_runtime_status_from_event(status, &AppServerEvent::Notification(
        crate::app_server::protocol::RpcNotification {
            method: method.into(), params: Some(params), raw: Value::Null,
        },
    ));
}

fn update_runtime_status_from_event(
    status: &Arc<Mutex<AppServerManagedRuntimeStatus>>,
    event: &AppServerEvent,
) {
    let AppServerEvent::Notification(notification) = event else {
        return;
    };
    let turn_id = notification
        .params
        .as_ref()
        .and_then(|params| params.pointer("/turn/id"))
        .and_then(Value::as_str);
    let observed_at = Utc::now().to_rfc3339();
    if let Ok(mut status) = status.lock() {
        *status
            .event_method_counts
            .entry(notification.method.clone())
            .or_default() += 1;
        // Sub-agent threads share this app-server connection; their turn and
        // status changes must not overwrite the bound thread's state.
        let notification_thread_id = notification
            .params
            .as_ref()
            .and_then(|params| params.get("threadId"))
            .and_then(Value::as_str);
        if notification_thread_id.is_some_and(|thread_id| thread_id != status.thread_id) {
            return;
        }
        let params = notification.params.as_ref().unwrap_or(&Value::Null);
        let bound = notification_thread_id == Some(status.thread_id.as_str())
            && params["agentId"].is_null();
        match notification.method.as_str() {
            "turn/started" if bound => {
                let Some(turn) = turn_id.filter(|t| !t.is_empty()) else { status.work.changed(); return };
                if status.work.ended(turn) { return; }
                if status.active_turn_id.as_deref() != Some(turn) {
                    status.work.begin(true);
                } else {
                    status.work.confirm_start();
                }
                crate::management::v2::admission::turn_started(&status.cutex_session_id);
                status.active_turn_id = Some(turn.into());
                status.active_turn_observed_at = Some(observed_at);
            }
            "turn/completed" if bound => {
                let Some(turn) = turn_id.filter(|t| !t.is_empty()) else { return };
                if status.active_turn_id.as_deref().is_none_or(|current| current == turn) {
                    crate::management::v2::admission::turn_completed(&status.cutex_session_id);
                    status.work.finish(Some(turn), true);
                    status.active_turn_id = None;
                    status.active_turn_observed_at = Some(observed_at);
                }
            }
            "thread/status/changed" if bound => {
                status.thread_status = params.get("status").cloned();
                status.thread_status_observed_at = Some(observed_at.clone());
                let kind = super::work_state::thread_kind(&params["status"]);
                if matches!(kind, Some("idle" | "notLoaded" | "systemError")) {
                    crate::management::v2::admission::turn_completed(&status.cutex_session_id);
                    let prior = status.active_turn_id.take();
                    status.work.finish(prior.as_deref(), kind != Some("systemError"));
                    status.active_turn_observed_at = Some(observed_at);
                } else if status.active_turn_id.is_none() {
                    status.work.changed();
                }
            }
            "thread/reverted" if bound => {
                crate::management::v2::admission::turn_completed(&status.cutex_session_id);
                let prior = status.active_turn_id.take();
                status.work.finish(prior.as_deref(), true);
                status.active_turn_observed_at = Some(observed_at);
            }
            method if bound && (method.starts_with("item/") ||
                matches!(method, "thread/toolGate/changed" | "claude/toolGate/changed")) => {
                let AppServerManagedRuntimeStatus { thread_id, active_turn_id, work, .. } = &mut *status;
                if let Some(turn) = active_turn_id {
                    work.observe(thread_id, turn, method, params);
                }
            }
            "thread/settings/updated" => {
                if let Some(thread_settings) = notification
                    .params
                    .as_ref()
                    .and_then(|params| params.get("threadSettings"))
                    .cloned()
                {
                    crate::app_server::live_settings::record(
                        &status.cutex_session_id,
                        &status.thread_id,
                        status.runtime_generation,
                        &thread_settings,
                    );
                    status.thread_settings = Some(thread_settings);
                    status.thread_settings_source = Some("thread/settings/updated".to_string());
                    status.thread_settings_complete = true;
                    status.thread_settings_observed_at = Some(observed_at);
                }
            }
            _ => {}
        }
    }
}

fn event_as_inbound(event: &AppServerEvent) -> Option<InboundMessage> {
    match event {
        AppServerEvent::Notification(notification) => {
            Some(InboundMessage::Notification(notification.clone()))
        }
        AppServerEvent::ServerRequest(request) => {
            Some(InboundMessage::ServerRequest(request.clone()))
        }
        AppServerEvent::ProtocolViolation { .. } | AppServerEvent::Disconnected { .. } => None,
    }
}

fn event_raw(event: &AppServerEvent) -> Option<&Value> {
    match event {
        AppServerEvent::Notification(n) => Some(&n.raw),
        AppServerEvent::ServerRequest(r) => Some(&r.raw),
        _ => None,
    }
}

/// Never persist an unresolved foreign or ephemeral thread under the parent
/// session's media grants. The repository handles verified routed descendants.
fn normalize_bound_event(context: &AppServerRuntimeEventContext, event: &mut AppServerEvent) -> anyhow::Result<()> {
    let (raw, params) = match event {
        AppServerEvent::Notification(n) => (&mut n.raw, &mut n.params),
        AppServerEvent::ServerRequest(n) => (&mut n.raw, &mut n.params),
        _ => return Ok(()),
    };
    if super::protocol::correlations(raw).thread_id.as_deref() != Some(context.thread_id.as_str()) {
        return Ok(());
    }
    crate::management::v2::event_blobs::EventBlobStore::open_default()?
        // Internal bookkeeping and approval decisions still need the complete
        // text. Only the durable event/journal copies get the display budget.
        .externalize_media(&context.cutex_session_id, raw)?;
    *params = raw.get("params").cloned();
    Ok(())
}

fn mark_event_received(status: &Arc<Mutex<AppServerManagedRuntimeStatus>>) {
    if let Ok(mut status) = status.lock() {
        status.last_event_at = Some(Utc::now().to_rfc3339());
    }
}

fn mark_error(status: &Arc<Mutex<AppServerManagedRuntimeStatus>>, error: String) {
    if let Ok(mut status) = status.lock() {
        status.last_error = Some(error);
    }
}

fn mark_disconnected(status: &Arc<Mutex<AppServerManagedRuntimeStatus>>, reason: &str) {
    if let Ok(mut status) = status.lock() {
        status.connected = false;
        status.last_error = Some(reason.to_string());
        status.mask_disconnected_turn();
    }
    // r274: the late-adoption observer re-plans without a store change.
    super::late_adoption::note_connection_lost();
}

/// The adapter sends `claude/*` notifications only to a peer that asked for
/// `claudeExtensions` (cute_claude `Engine.broadcast`). The observer needs
/// `claude/task/updated` (a background subagent's `notifyParent` becomes the
/// "Claude Task" message); without the flag it never arrived (r247). The
/// high-volume frames nothing here reads stay opted out; any other `claude/*`
/// method is ignored by the Claude event sink.
pub const CLAUDE_OBSERVER_OPT_OUTS: &[&str] = &[
    "claude/runtime/event",
    "claude/runtime/statusChanged",
    "claude/model/observed",
    "claude/input/contextPersisted",
    "claude/input/statusChanged",
];

fn claude_observer_notifications(options: &mut AppServerClientOptions) {
    // Only the authenticated Management observer drives delegation cancellation.
    options.extra_capabilities.insert("claudeJobControl".to_string(), Value::Bool(true));
    options
        .extra_capabilities
        .insert("claudeExtensions".to_string(), Value::Bool(true));
    options.opt_out_notification_methods = CLAUDE_OBSERVER_OPT_OUTS.iter()
        // 054 §2.11: the input ledger maps contextPersisted (stageChanged is not opted out).
        .filter(|method| !(**method == "claude/input/contextPersisted" && crate::management::v2::input_ledger::enabled()))
        .map(|method| method.to_string()).collect();
}

#[cfg(test)]
#[path = "live_ingress_tests.rs"]
mod live_ingress_tests;

#[cfg(test)]
#[path = "reconnect_backlog_tests.rs"]
mod reconnect_backlog_tests;

#[cfg(test)]
mod tests {
    #[test]
    fn native_subagent_start_and_resume_read_connected_feature_even_with_explicit_parent_rules() {
        fn read(socket: &mut tungstenite::WebSocket<std::net::TcpStream>) -> Value {
            serde_json::from_str(socket.read().unwrap().into_text().unwrap().as_ref()).unwrap()
        }
        let listener = std::net::TcpListener::bind(("127.0.0.1",0)).unwrap();
        let endpoint = AppServerEndpoint::LoopbackWebSocket {url:format!("ws://{}",listener.local_addr().unwrap()),bearer_token:None};
        let server = std::thread::spawn(move || {
            let (stream,_) = listener.accept().unwrap();
            stream.set_nonblocking(false).unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            let mut socket = tungstenite::accept(stream).unwrap();
            let init = read(&mut socket);
            socket.send(tungstenite::Message::Text(json!({"id":init["id"],"result":{"userAgent":"fixture"}}).to_string().into())).unwrap();
            assert_eq!(read(&mut socket)["method"],"initialized");
            for supported in [false,true,false,true] {
                let request = read(&mut socket);
                assert_eq!(request["method"],"config/read");
                let features = if supported {json!({"multi_agent_v2":{"enabled":true}})} else {json!({"multi_agent":true})};
                socket.send(tungstenite::Message::Text(json!({"id":request["id"],"result":{"config":{"features":features}}}).to_string().into())).unwrap();
            }
            let _ = socket.read();
        });
        let client = AppServerClient::connect(AppServerClientOptions::new(endpoint)).unwrap();
        for resume in [false,true] {
            for supported in [false,true] {
                let original = Some(std::collections::BTreeMap::from([("owner.key".into(),json!("kept"))]));
                let augmentation = crate::memory::LaunchAugmentation {
                    native_subagent:Some(crate::memory::NativeSubagentContext {parent_name:"parent".into(),project:None}),
                    memory:None,harness:None,
                };
                let bootstrap = if resume {
                    ThreadBootstrap::Resume(ThreadResumeParams {thread_id:"thread".into(),cwd:Some(std::env::temp_dir()),developer_instructions:Some("parent rules".into()),config:original.clone(),launch_augmentation:Some(augmentation),..Default::default()})
                } else {
                    ThreadBootstrap::Start(ThreadStartParams {cwd:Some(std::env::temp_dir()),developer_instructions:Some("parent rules".into()),config:original.clone(),launch_augmentation:Some(augmentation),..Default::default()})
                };
                let resolved = resolve_bootstrap_launch_augmentation(&client.handle(),bootstrap);
                let config = match resolved {ThreadBootstrap::Start(p)=>p.config,ThreadBootstrap::Resume(p)=>p.config};
                if supported {
                    assert!(config.as_ref().unwrap().contains_key("features.multi_agent_v2.subagent_developer_instructions"));
                } else {
                    assert_eq!(serde_json::to_vec(&config).unwrap(),serde_json::to_vec(&original).unwrap());
                }
            }
        }
        client.handle().shutdown().unwrap();
        server.join().unwrap();
    }

    #[test]
    fn native_subagent_unknown_or_legacy_features_preserve_config_bytes() {
        use serde_json::json;
        let features = [None, Some(json!({})), Some(json!({"features":{"multi_agent":true}})),
            Some(json!({"features":{"multi_agent_v2":true}})),
            Some(json!({"features":{"multi_agent_v2":{}}})),
            Some(json!({"features":{"multi_agent_v2":{"enabled":"true"}}}))];
        for effective in features {
            for original in [None, Some(std::collections::BTreeMap::new()),
                Some(std::collections::BTreeMap::from([
                    ("features.multi_agent".to_string(), json!(true)),
                    ("developer_instructions".to_string(), json!("owner configuration")),
                ]))] {
                let before = serde_json::to_vec(&original).unwrap();
                let mut config = original;
                super::apply_native_subagent_instructions(&mut config, Some("child frame".into()), effective.as_ref());
                assert_eq!(serde_json::to_vec(&config).unwrap(), before);
            }
        }
    }

    #[test]
    fn native_subagent_supported_feature_requires_instructions_and_preserves_other_keys() {
        use serde_json::json;
        let effective = json!({"features":{"multi_agent_v2":{"enabled":false}}});
        let mut config = None;
        super::apply_native_subagent_instructions(&mut config, None, Some(&effective));
        assert!(config.is_none());
        let mut config = Some(std::collections::BTreeMap::from([("owner.key".into(),json!("kept"))]));
        super::apply_native_subagent_instructions(&mut config, Some("child frame".into()), Some(&effective));
        let config = config.unwrap();
        assert_eq!(config["owner.key"], json!("kept"));
        assert_eq!(config["features.multi_agent_v2.subagent_developer_instructions"],json!("child frame"));
        assert_eq!(config["features.multi_agent_v2.preserve_fork_prefix"],json!(false));
    }

    #[test]
    fn native_subagent_profile_requirements_are_installed_once() {
        const KEY:&str="features.multi_agent_v2.subagent_developer_instructions";
        let mut config=Some(std::collections::BTreeMap::from([(KEY.into(),serde_json::json!("CHILD_PROFILE_RULE"))]));
        super::apply_native_subagent_instructions(&mut config,Some("Child context\nCHILD_PROFILE_RULE\n".into()),Some(&serde_json::json!({"features":{"multi_agent_v2":{"enabled":true}}})));
        let config=config.unwrap();
        assert_eq!(config[KEY].as_str().unwrap().matches("CHILD_PROFILE_RULE").count(),1);
        assert_eq!(config["features.multi_agent_v2.preserve_fork_prefix"],serde_json::json!(false));
    }

    #[test]
    fn event_media_shaping_never_truncates_internal_approval_or_answer_text() {
        use super::*;
        let context=AppServerRuntimeEventContext {
            cutex_session_id:format!("cutex.{}",uuid::Uuid::new_v4()),thread_id:"thread-1".into(),
            claude_account_id: None,
            runtime_generation:1,runtime_backend:"test".into(),full_text_item_terminal:false,launched_profile:None,launched_profile_id:None,
            usage:Default::default(),schema:Default::default(),
        };
        let command=format!("{}; dangerous suffix must remain visible","echo safe; ".repeat(50_000));
        let raw=serde_json::json!({"id":7,"method":"item/commandExecution/requestApproval","params":{"threadId":"thread-1","command":command}});
        let mut event=AppServerEvent::ServerRequest(super::super::protocol::RpcServerRequest {
            id:serde_json::json!(7),method:"item/commandExecution/requestApproval".into(),params:raw.get("params").cloned(),raw:raw.clone(),
        });
        normalize_bound_event(&context,&mut event).unwrap();
        let AppServerEvent::ServerRequest(request)=event else {panic!("server request");};
        assert_eq!(request.raw,raw,"only persisted display copies may be text-truncated");
        assert_eq!(request.params.as_ref().unwrap()["command"],command);
    }

    use std::fs;
    #[cfg(unix)]
    use std::os::unix::net::UnixListener;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use serde_json::json;
    #[cfg(unix)]
    use tungstenite::Message;
    #[cfg(unix)]
    use tungstenite::WebSocket;

    use super::*;
    use crate::agent_bus::delivery::AgentDeliveryMode;

    #[test]
    fn resume_snapshot_keeps_collaboration_mode() {
        let response = json!({
            "model": "m",
            "reasoningEffort": "high",
            "collaborationMode": { "mode": "plan", "settings": { "model": "m", "reasoning_effort": "high", "developer_instructions": null } },
        });
        let settings = thread_settings_from_resume_response(&response);
        assert_eq!(settings["collaborationMode"]["mode"], "plan");
        assert_eq!(settings["effort"], "high");
        assert!(thread_settings_from_resume_response(&json!({ "model": "m" })).get("collaborationMode").is_none());
    }
    use crate::agent_bus::model::AgentBusMessage;
    use crate::agent_bus::model::AgentBusRegisterRequest;
    use crate::agent_bus::model::AgentRegistrationClass;
    use crate::app_server::bus_bridge::AppServerAgentBusBridgeOptions;
    use crate::app_server::client::saturated_event_client_for_test;
    use crate::app_server::commands::ThreadInterAgentMessageParams;
    use crate::app_server::commands::ThreadReadParams;

    #[cfg(unix)]
    use crate::test_support::short_socket_test_directory;

    fn connected_saturated_manager() -> (AppServerRuntimeManager, Arc<AtomicBool>) {
        let (client, send_attempted_rx) = saturated_event_client_for_test();
        send_attempted_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("actor attempted saturated event send");
        let handle = client.handle();
        let (stop_tx, stop_rx) = mpsc::sync_channel(1);
        let worker = thread::spawn(move || {
            stop_rx.recv().expect("manager stop signal");
            drop(client);
        });
        let runtime_alive = Arc::new(AtomicBool::new(true));
        let status = Arc::new(Mutex::new(AppServerManagedRuntimeStatus {
            claude_diagnostics: None,
            background_work: Default::default(),
            cutex_session_id: "saturated-close".to_string(),
            thread_id: "thread-1".to_string(),
            runtime_generation: 1,
            connected: true,
            active_turn_id: None,
            active_turn_observed_at: None,
            thread_status: None,
            thread_status_observed_at: None,
            thread_settings: None,
            thread_settings_source: None,
            thread_settings_complete: false,
            thread_settings_observed_at: None,
            runtime_workspace_roots: None,
            instruction_sources: None,
            resume_snapshot_observed_at: None,
            work: Default::default(),
            event_method_counts: HashMap::new(),
            same_service_context_v1: false,
            initialized_user_agent: None,
            last_event_at: None,
            last_error: None,
        }));
        let manager = AppServerRuntimeManager::without_event_sink();
        manager
            .runtimes
            .lock()
            .expect("runtime manager lock")
            .insert(
                "saturated-close".to_string(),
                ManagedRuntime {
                    developer_instructions: None,
                    supports_owner_carries: false,
                    supports_owner_input_batch: false,
                    supports_owner_carry_return: false,
                    supports_cutex_ingress: true,
                    endpoint: AppServerEndpoint::LoopbackWebSocket {
                        url: "ws://127.0.0.1:1".to_string(),
                        bearer_token: None,
                    },
                    handle,
                    status,
                    stop_tx,
                    worker: Some(worker),
                    agent_bus_bridge: None,
                    agent_bus_bridge_starting: false,
                    runtime_alive: runtime_alive.clone(),
                },
            );

        (manager, runtime_alive)
    }

    #[test]
    fn manager_disconnect_completes_when_event_queue_is_saturated() {
        let (manager, _) = connected_saturated_manager();
        let manager_for_disconnect = manager.clone();
        let (disconnect_done_tx, disconnect_done_rx) = mpsc::sync_channel(1);
        let disconnect_thread = thread::spawn(move || {
            let result = manager_for_disconnect.disconnect("saturated-close");
            disconnect_done_tx
                .send(result)
                .expect("signal manager disconnect completion");
        });
        let disconnected = disconnect_done_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("manager disconnect must not hang on a saturated event queue")
            .expect("manager disconnect should succeed");
        assert!(disconnected);
        disconnect_thread.join().expect("manager disconnect thread");
        assert!(manager
            .status("saturated-close")
            .expect("runtime status")
            .is_none());
    }

    /// EVA 2026-11-04: a refresh held the manager lock across the bus call,
    /// while the bus's register handler read this manager. Everything behind
    /// the lock and the bus's state lock stalled for the 120 s read timeout.
    #[test]
    fn registration_refresh_leaves_the_manager_free_during_the_bus_call() {
        struct ReadsManager {
            manager: Mutex<Option<AppServerRuntimeManager>>,
            answered: AtomicUsize,
        }
        impl RuntimeAgentBus for ReadsManager {
            fn register(&self, _: &AgentBusRegisterRequest) -> anyhow::Result<()> {
                let Some(manager) = self.manager.lock().unwrap().clone() else { return Ok(()) };
                let (done, wait) = mpsc::sync_channel(1);
                thread::spawn(move || {
                    let _ = done.send(manager.status("saturated-close").map(|status| status.is_some()));
                });
                if matches!(wait.recv_timeout(Duration::from_secs(5)), Ok(Ok(true))) {
                    self.answered.fetch_add(1, Ordering::SeqCst);
                }
                Ok(())
            }
            fn unregister(&self, _: &str) -> anyhow::Result<bool> { Ok(true) }
            fn poll(&self, _: &str) -> anyhow::Result<Vec<AgentBusMessage>> { Ok(vec![]) }
            fn ack(&self, _: &str, ids: &[String]) -> anyhow::Result<usize> { Ok(ids.len()) }
        }
        let (manager, _) = connected_saturated_manager();
        let bus = Arc::new(ReadsManager { manager: Mutex::new(None), answered: AtomicUsize::new(0) });
        let mut options = AppServerAgentBusBridgeOptions::new(AgentBusRegisterRequest {
            id: "runtime-refresh".into(), name: "refresh".into(), base_name: None,
            thread_name: None, path_key: None, session_id: Some("thread-1".into()),
            profile: "test".into(), cwd: "/test".into(), pid: 42,
            host_id: Some("test-host".into()), groups: vec![],
            registration_class: AgentRegistrationClass::Persistent,
        }, "thread-1");
        options.registration_only = true;
        manager.ensure_agent_bus_bridge("saturated-close", bus.clone(), options).unwrap();
        *bus.manager.lock().unwrap() = Some(manager.clone());
        let status = manager.refresh_agent_bus_registration("saturated-close").unwrap().unwrap();
        assert!(status.registered);
        assert!(bus.answered.load(Ordering::SeqCst) >= 1, "the manager answered during the bus call");
        *bus.manager.lock().unwrap() = None;
        manager.disconnect("saturated-close").unwrap();
    }

    #[test]
    fn observer_registration_retry_preserves_native_connection_and_reuses_bridge() {
        struct RecoveringBus { attempts: AtomicUsize }
        impl RuntimeAgentBus for RecoveringBus {
            fn register(&self, _: &AgentBusRegisterRequest) -> anyhow::Result<()> {
                if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    anyhow::bail!("simulated bus unavailable");
                }
                Ok(())
            }
            fn unregister(&self, _: &str) -> anyhow::Result<bool> { Ok(true) }
            fn poll(&self, _: &str) -> anyhow::Result<Vec<AgentBusMessage>> { Ok(vec![]) }
            fn ack(&self, _: &str, ids: &[String]) -> anyhow::Result<usize> { Ok(ids.len()) }
        }
        let (manager, alive) = connected_saturated_manager();
        let status_before = manager.runtimes.lock().unwrap()["saturated-close"].status.clone();
        let bus = Arc::new(RecoveringBus { attempts: AtomicUsize::new(0) });
        let mut options = AppServerAgentBusBridgeOptions::new(AgentBusRegisterRequest {
            id: "runtime-observer".into(), name: "observer".into(), base_name: None,
            thread_name: None, path_key: None, session_id: Some("thread-1".into()),
            profile: "test".into(), cwd: "/test".into(), pid: 42,
            host_id: Some("test-host".into()), groups: vec![],
            registration_class: AgentRegistrationClass::Persistent,
        }, "thread-1");
        options.registration_only = true;
        assert!(manager.ensure_agent_bus_bridge("saturated-close", bus.clone(), options.clone()).is_err());
        assert!(manager.status("saturated-close").unwrap().unwrap().connected);
        assert!(alive.load(Ordering::Acquire));
        assert!(manager.agent_bus_status("saturated-close").unwrap().is_none());
        assert!(!manager.runtimes.lock().unwrap()["saturated-close"].agent_bus_bridge_starting);
        let bridge = manager.ensure_agent_bus_bridge("saturated-close", bus.clone(), options.clone()).unwrap();
        assert!(bridge.running && bridge.registered);
        assert!(Arc::ptr_eq(&status_before, &manager.runtimes.lock().unwrap()["saturated-close"].status));
        let reused = manager.ensure_agent_bus_bridge("saturated-close", bus.clone(), options).unwrap();
        assert!(reused.registered);
        assert_eq!(bus.attempts.load(Ordering::SeqCst), 2);
        assert!(alive.load(Ordering::Acquire));
        manager.disconnect("saturated-close").unwrap();
        assert!(!alive.load(Ordering::Acquire));
    }

    #[test]
    fn b3_regression_latest_completion_beats_an_older_in_progress_row() {
        let response = json!({"thread":{"id":"t","status":"active","turns":[
            {"id":"old","status":"inProgress"},{"id":"latest","status":"completed"}]}});
        assert_eq!(active_turn_id_from_thread_response(&response), None);
    }

    #[test]
    fn b3_regression_string_idle_is_terminal_on_reconnect() {
        let response = json!({"thread":{"id":"t","status":"idle",
            "turns":[{"id":"abandoned","status":"inProgress"}]}});
        assert_eq!(active_turn_id_from_thread_response(&response), None);
    }

    #[test]
    fn bounded_resume_preserves_live_turn_without_historical_payloads() {
        let mut response = json!({"thread":{"id":"thread-1","status":{"type":"active"},"turns":[]},
            "initialTurnsPage":{"data":[{"id":"live-turn","status":"inProgress","items":[]}],"nextCursor":"older"}});
        assert_eq!(active_turn_id_from_thread_response(&response).as_deref(), Some("live-turn"));
        response["thread"]["status"]["type"] = json!("idle");
        assert_eq!(active_turn_id_from_thread_response(&response), None);
        response["thread"]["status"]["type"] = json!("active");
        response["initialTurnsPage"]["data"][0]["status"] = json!("completed");
        assert_eq!(active_turn_id_from_thread_response(&response), None);
    }

    #[test]
    fn idle_resume_ignores_historical_in_progress_turn() {
        let response = json!({
            "thread": {
                "id": "thread-1",
                "status": { "type": "idle" },
                "turns": [
                    { "id": "orphaned-turn", "status": "inProgress", "items": [] }
                ]
            }
        });

        assert!(active_turn_id_from_thread_response(&response).is_none());
    }

    /// r274.2 item 4 (host-a 11-03): the Claude adapter's resume is `active`
    /// with no turns; the running turn comes from ONE `thread/turns/list`
    /// page (newest, no items). A resume that names it, or a thread that is
    /// not active, reads nothing; an ended newest turn or an unreadable page
    /// recovers nothing.
    #[test]
    fn connect_recovers_the_running_turn_from_the_runtime() {
        let active = json!({"thread": {"id": "t", "status": {"type": "active", "activeFlags": []}, "turns": []}});
        let mut calls = Vec::new();
        let page = |data: Value| {
            move |method: &str, params: Value| -> Result<Value, String> {
                assert_eq!(method, "thread/turns/list");
                assert_eq!(params, json!({"threadId": "t", "cursor": null, "limit": 1, "sortDirection": "desc", "itemsView": "notLoaded"}));
                Ok(json!({"data": data.clone(), "nextCursor": null}))
            }
        };
        let mut running = page(json!([{"id": "live", "status": "inProgress", "items": []}]));
        assert_eq!(recover_active_turn(&active, "t", &mut Default::default(), &mut running).as_deref(), Some("live"));
        let mut ended = page(json!([{"id": "done", "status": "completed", "items": []}]));
        assert_eq!(recover_active_turn(&active, "t", &mut Default::default(), &mut ended), None, "the newest turn already ended");
        let mut empty = page(json!([]));
        assert_eq!(recover_active_turn(&active, "t", &mut Default::default(), &mut empty), None);
        let mut unreadable = |_: &str, _: Value| -> Result<Value, String> { Err("unreadable".into()) };
        assert_eq!(recover_active_turn(&active, "t", &mut Default::default(), &mut unreadable), None);
        let mut record = |method: &str, _: Value| -> Result<Value, String> {
            calls.push(method.to_string());
            Err("must not be called".into())
        };
        let named = json!({"thread": {"id": "t", "status": {"type": "active"},
            "turns": [{"id": "named", "status": "inProgress", "items": []}]}});
        assert_eq!(recover_active_turn(&named, "t", &mut Default::default(), &mut record).as_deref(), Some("named"));
        for status in ["idle", "notLoaded", "systemError", "unknown"] {
            let response = json!({"thread": {"id": "t", "status": {"type": status}, "turns": []}});
            assert_eq!(recover_active_turn(&response, "t", &mut Default::default(), &mut record), None, "{status}");
        }
        let missing = json!({"thread": {"id": "t", "turns": []}});
        assert_eq!(recover_active_turn(&missing, "t", &mut Default::default(), &mut record), None);
        assert!(calls.is_empty(), "{calls:?}");
    }

    #[cfg(unix)]
    #[test]
    fn manager_interrupts_active_turn_before_runtime_stop() {
        for bounded in [false, true] {
            let directory = short_socket_test_directory();
            let socket_path = directory.join("app-server.sock");
            let listener = UnixListener::bind(&socket_path).expect("bind test socket");
            let server = thread::spawn(move || {
                let (stream, _) = listener.accept().expect("accept client");
                let mut socket = tungstenite::accept(stream).expect("accept websocket");
                initialize_test_connection(&mut socket);
                let resume = read_json(&mut socket);
                assert_eq!(resume["method"], "thread/resume");
                write_json(
                    &mut socket,
                    json!({
                        "id": resume["id"].clone(),
                        "result": {
                            "thread": {
                                "id": "thread-1",
                                "status": { "type": "active", "activeFlags": [] },
                                "turns": if bounded { json!([]) } else { json!([
                                    { "id": "turn-1", "status": "inProgress", "items": [] }
                                ]) }
                            },
                            "initialTurnsPage": if bounded { json!({"data":[
                                {"id":"turn-1","status":"inProgress","items":[]}
                            ],"nextCursor":"older"}) } else { serde_json::Value::Null }
                        }
                    }),
                );
                let interrupt = read_json(&mut socket);
                assert_eq!(interrupt["method"], "turn/interrupt");
                assert_eq!(interrupt["params"]["threadId"], "thread-1");
                assert_eq!(interrupt["params"]["turnId"], "turn-1");
                write_json(
                    &mut socket,
                    json!({
                        "method": "turn/completed",
                        "params": {
                            "threadId": "thread-1",
                            "turn": { "id": "turn-1", "status": "interrupted", "items": [] }
                        }
                    }),
                );
                write_json(
                    &mut socket,
                    json!({ "id": interrupt["id"].clone(), "result": {} }),
                );
                let _ = socket.read();
            });

            let manager = AppServerRuntimeManager::without_event_sink();
            manager
                .connect_endpoint(
                    "cutex-1",
                    AppServerEndpoint::UnixSocket {
                        socket_path: socket_path.clone(),
                    },
                    directory.join("journal.jsonl").display().to_string(),
                    AppServerSchemaIdentity {
                        version: "test-schema".to_string(),
                        sha256: "test-schema-sha256".to_string(),
                    },
                    ThreadBootstrap::Resume(ThreadResumeParams {
                        thread_id: "thread-1".to_string(),
                        ..Default::default()
                    }),
                    1,
                    "host",
                    None,
                )
                .expect("connect managed runtime");

            assert_eq!(
                manager
                    .interrupt_active_turn("cutex-1")
                    .expect("interrupt active turn")
                    .as_deref(),
                Some("turn-1")
            );
            for _ in 0..20 {
                if manager
                    .status("cutex-1")
                    .expect("runtime status")
                    .expect("connected runtime")
                    .active_turn_id
                    .is_none()
                {
                    break;
                }
                thread::sleep(Duration::from_millis(10));
            }
            assert!(
                manager
                    .status("cutex-1")
                    .expect("runtime status")
                    .expect("connected runtime")
                    .active_turn_id
                    .is_none()
            );
            assert!(manager.disconnect("cutex-1").expect("disconnect runtime"));
            server.join().expect("server thread");
            fs::remove_dir_all(directory).expect("remove test directory");
        }
    }

    #[cfg(unix)]
    mod mailbox_control {
        use super::*;
        use crate::app_server::commands::ThreadInterAgentMessageStatusParams;
        use std::os::unix::net::UnixStream;

        struct Peer {
            submitter: Arc<AppServerControlSubmitter>,
            listener: UnixListener,
            directory: std::path::PathBuf,
        }

        impl Peer {
            fn new() -> Self {
                let directory = short_socket_test_directory();
                let socket_path = directory.join("control.sock");
                let listener = UnixListener::bind(&socket_path).unwrap();
                listener.set_nonblocking(true).unwrap();
                let endpoint = AppServerEndpoint::UnixSocket { socket_path };
                let submitter = Arc::new(AppServerControlSubmitter::new(endpoint));
                Self { submitter, listener, directory }
            }

            fn accept(&self) -> WebSocket<UnixStream> {
                let deadline = Instant::now() + Duration::from_secs(5);
                let stream = loop {
                    match self.listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                            thread::sleep(Duration::from_millis(2));
                        }
                        Err(e) => panic!("expected a control connection: {e}"),
                    }
                };
                stream.set_nonblocking(false).unwrap();
                stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                tungstenite::accept(stream).unwrap()
            }

            fn busy(&self, id: &'static str) -> JoinHandle<anyhow::Result<bool>> {
                let submitter = self.submitter.clone();
                thread::spawn(move || submitter.thread_busy(id))
            }

            fn submit(&self) -> JoinHandle<anyhow::Result<String>> {
                let submitter = self.submitter.clone();
                thread::spawn(move || {
                    submitter.submit_inter_agent_message(&ThreadInterAgentMessageParams {
                        thread_id: "thread-a".into(),
                        message_id: "once".into(),
                        author: "/root/sender".into(),
                        author_metadata: None,
                        recipient: "/root/receiver".into(),
                        recipient_metadata: None,
                        other_recipients: vec![],
                        content: "hello".into(),
                        delivery_mode: AgentDeliveryMode::Soon,
                    })
                })
            }

            fn assert_unlocked(&self) {
                assert!(self.submitter.connection.try_lock().is_ok());
            }
        }

        impl Drop for Peer {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.directory);
            }
        }

        fn respond_busy(socket: &mut WebSocket<UnixStream>, id: &str) {
            let req = read_json(socket);
            assert_eq!(req["method"], "thread/read");
            assert_eq!(req["params"]["threadId"], id);
            write_json(socket, json!({"id":req["id"],"result":{"thread":{"status":{"type":"active"}}}}));
        }

        fn reject(socket: &mut WebSocket<UnixStream>, req: &Value) {
            write_json(socket, json!({"id":req["id"],"error":{"code":-32000,"message":"injected failure"}}));
        }

        #[test]
        fn cold_race_uses_only_the_winner_and_rejects_retired_generations() {
            for retire in [false, true] {
                let peer = Peer::new();
                let first = peer.busy("slow");
                let mut slow = peer.accept();
                // Hold initialize until a competing caller finishes an RPC.
                peer.assert_unlocked();
                let second = peer.busy("winner");
                let mut winner = peer.accept();
                initialize_test_connection(&mut winner);
                if retire {
                    let req = read_json(&mut winner);
                    assert_eq!(req["params"]["threadId"], "winner");
                    reject(&mut winner, &req);
                    assert!(second.join().unwrap().is_err());
                } else {
                    respond_busy(&mut winner, "winner");
                    assert!(second.join().unwrap().unwrap());
                }
                initialize_test_connection(&mut slow);
                if retire {
                    let err = first.join().unwrap().unwrap_err();
                    assert!(err.to_string().contains("superseded"));
                    assert!(peer.submitter.slot().unwrap().current.is_none());
                } else {
                    respond_busy(&mut winner, "slow");
                    assert!(first.join().unwrap().unwrap());
                }
                assert!(!matches!(slow.read(), Ok(Message::Text(_))), "loser sent an RPC");
            }
        }

        #[test]
        fn late_submit_error_cannot_replay_or_retire_replacement_after_status_failure() {
            let peer = Peer::new();
            let pending = peer.submit();
            let mut old = peer.accept();
            initialize_test_connection(&mut old);
            let submit = read_json(&mut old);
            assert_eq!(submit["method"], "thread/inter_agent_message");
            assert_eq!(submit["params"]["messageId"], "once");
            assert_eq!(submit["params"]["threadId"], "thread-a");
            peer.assert_unlocked();

            let submitter = peer.submitter.clone();
            let status = thread::spawn(move || submitter.inter_agent_message_status(
                &ThreadInterAgentMessageStatusParams { thread_id: "thread-a".into(), messages: vec![] }
            ));
            let query = read_json(&mut old);
            assert_eq!(query["method"], "thread/inter_agent_message/status");
            assert_ne!(query["id"], submit["id"]);
            peer.assert_unlocked();
            reject(&mut old, &query);
            assert!(status.join().unwrap().is_err());

            let next = peer.busy("next");
            let mut replacement = peer.accept();
            initialize_test_connection(&mut replacement);
            respond_busy(&mut replacement, "next");
            assert!(next.join().unwrap().unwrap());
            // The old worker must still deliver its pending response.
            reject(&mut old, &submit);
            let error = pending.join().unwrap().unwrap_err();
            assert!(format!("{error:#}").contains("injected failure"));
            let last = peer.busy("last");
            respond_busy(&mut replacement, "last");
            assert!(last.join().unwrap().unwrap());
            assert_eq!(peer.listener.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
        }

        #[test]
        fn disconnect_after_submit_leaves_the_outcome_unknown_without_resending() {
            let peer = Peer::new();
            let pending = peer.submit();
            let mut old = peer.accept();
            initialize_test_connection(&mut old);
            let submit = read_json(&mut old);
            assert_eq!(submit["method"], "thread/inter_agent_message");
            assert_eq!(submit["params"]["messageId"], "once");
            drop(old);
            assert!(pending.join().unwrap().is_err());
            assert_eq!(peer.listener.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);

            let next = peer.busy("after-disconnect");
            let mut replacement = peer.accept();
            initialize_test_connection(&mut replacement);
            respond_busy(&mut replacement, "after-disconnect");
            assert!(next.join().unwrap().unwrap());
        }

        #[test]
        fn failed_initialize_does_not_poison_next_call() {
            let peer = Peer::new();
            let first = peer.busy("first");
            let mut broken = peer.accept();
            let init = read_json(&mut broken);
            assert_eq!(init["method"], "initialize");
            peer.assert_unlocked();
            reject(&mut broken, &init);
            assert!(first.join().unwrap().is_err());
            let retry = peer.busy("retry");
            let mut next = peer.accept();
            initialize_test_connection(&mut next);
            respond_busy(&mut next, "retry");
            assert!(retry.join().unwrap().unwrap());
        }
    }

    #[cfg(unix)]
    #[test]
    fn mailbox_control_connection_progresses_while_primary_events_are_backpressured() {
        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let server = thread::spawn(move || {
            let (primary_stream, _) = listener.accept().expect("accept primary client");
            let mut primary =
                tungstenite::accept(primary_stream).expect("accept primary websocket");
            initialize_test_connection(&mut primary);
            write_json(
                &mut primary,
                json!({ "method": "item/agentMessage/delta", "params": { "delta": "one" } }),
            );
            write_json(
                &mut primary,
                json!({ "method": "item/agentMessage/delta", "params": { "delta": "two" } }),
            );

            let (control_stream, _) = listener.accept().expect("accept control client");
            let mut control =
                tungstenite::accept(control_stream).expect("accept control websocket");
            initialize_test_connection(&mut control);
            let request = read_json(&mut control);
            assert_eq!(request["method"], "thread/inter_agent_message");
            assert_eq!(request["params"]["messageId"], "message-1");
            write_json(
                &mut control,
                json!({
                    "id": request["id"].clone(),
                    "result": { "submissionId": "submission-1" }
                }),
            );
        });

        let endpoint = AppServerEndpoint::UnixSocket {
            socket_path: socket_path.clone(),
        };
        let mut primary_options = AppServerClientOptions::new(endpoint.clone());
        primary_options.event_capacity = 1;
        let primary = AppServerClient::connect(primary_options).expect("connect primary client");
        thread::sleep(Duration::from_millis(50));

        let submitter = AppServerControlSubmitter::new(endpoint);
        let submission_id = submitter
            .submit_inter_agent_message(&ThreadInterAgentMessageParams {
                thread_id: "thread-1".to_string(),
                message_id: "message-1".to_string(),
                author: "/root/sender".to_string(),
                author_metadata: None,
                recipient: "/root/receiver".to_string(),
                recipient_metadata: None,
                other_recipients: Vec::new(),
                content: "hello".to_string(),
                delivery_mode: AgentDeliveryMode::Soon,
            })
            .expect("submit through isolated control connection");
        assert_eq!(submission_id, "submission-1");

        primary
            .recv_event_timeout(Duration::from_secs(1))
            .expect("receive first primary event")
            .expect("first primary event");
        primary
            .recv_event_timeout(Duration::from_secs(1))
            .expect("receive second primary event")
            .expect("second primary event");
        drop(submitter);
        drop(primary);
        server.join().expect("server thread");
        let _ = fs::remove_file(socket_path);
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[cfg(unix)]
    #[test]
    fn manager_resumes_thread_forwards_events_and_exposes_commands() {
        // The runtime normalizes bound events through the default media store.
        if crate::test_support::test_runs_in_private_home(
            "app_server::manager::tests::manager_resumes_thread_forwards_events_and_exposes_commands",
        ) {
            return;
        }
        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept client");
            let mut socket = tungstenite::accept(stream).expect("accept websocket");
            initialize_test_connection(&mut socket);
            let resume = read_json(&mut socket);
            assert_eq!(resume["method"], "thread/resume");
            write_json(
                &mut socket,
                json!({
                    "id": resume["id"].clone(),
                    "result": {
                        "thread": {
                            "id": "thread-1",
                            "status": { "type": "idle" }
                        },
                        "model": "gpt-test",
                        "activePermissionProfile": { "id": ":workspace" },
                        "runtimeWorkspaceRoots": ["/workspace", "/shared"],
                        "instructionSources": ["/workspace/AGENTS.md"]
                    }
                }),
            );
            for method in ["thread/realtime/sdp", "thread/realtime/error", "thread/realtime/unknown"] {
                write_json(&mut socket, json!({"method":method,"params":{
                    "threadId":"thread-1","sdp":"a=ice-pwd:voice-canary","message":"voice-canary"
                }}));
            }
            write_json(&mut socket, json!({"method":"thread/realtime/future","id":"realtime-request",
                "params":{"threadId":"thread-1","sdp":"a=ice-pwd:voice-canary"}}));
            let rejection = read_json(&mut socket);
            assert_eq!(rejection["id"], "realtime-request");
            assert_eq!(rejection["error"]["code"], -32601);
            assert!(!rejection.to_string().contains("voice-canary"));
            write_json(
                &mut socket,
                json!({ "method": "future/native/event", "params": { "threadId": "thread-1" } }),
            );
            let read = read_json(&mut socket);
            assert_eq!(read["method"], "thread/read");
            write_json(
                &mut socket,
                json!({ "id": read["id"].clone(), "result": { "thread": { "id": "thread-1" } } }),
            );
            // Inventory polling may race the foreground read and bridge start.
            // Keep this fake runtime alive until the client actually closes it.
            loop {
                match socket.read() {
                    Ok(Message::Text(text)) => {
                        let request: Value = serde_json::from_str(text.as_ref()).unwrap();
                        let result = match request["method"].as_str() {
                            Some("claude/tasks/list") => json!({"tasks":[],"completeInventory":false}),
                            Some("thread/backgroundTerminals/list" | "thread/loaded/list") => json!({"data":[],"nextCursor":null}),
                            other => panic!("unexpected request after thread/read: {other:?}"),
                        };
                        write_json(&mut socket, json!({"id":request["id"],"result":result}));
                    }
                    Ok(Message::Ping(payload)) => socket.send(Message::Pong(payload)).unwrap(),
                    Ok(Message::Close(_)) | Err(_) => break,
                    Ok(message) => panic!("unexpected frame after thread/read: {message:?}"),
                }
            }
        });

        let (event_tx, event_rx) = mpsc::channel();
        let manager = AppServerRuntimeManager::new(Arc::new(
            move |context: &AppServerRuntimeEventContext, event: &AppServerEvent| {
                let _ = event_tx.send((
                    context.cutex_session_id.clone(),
                    context.launched_profile.clone(),
                    event.clone(),
                ));
                Ok(())
            },
        ));
        let journal_path = directory.join("native-events.jsonl");
        let result = manager
            .connect_endpoint(
                "cutex-1",
                AppServerEndpoint::UnixSocket {
                    socket_path: socket_path.clone(),
                },
                journal_path.display().to_string(),
                AppServerSchemaIdentity {
                    version: "test-schema".to_string(),
                    sha256: "test-schema-sha256".to_string(),
                },
                ThreadBootstrap::Resume(ThreadResumeParams {
                    thread_id: "thread-1".to_string(),
                    ..Default::default()
                }),
                1,
                "host",
                Some("profile-a".to_string()),
            )
            .expect("connect managed runtime");
        assert_eq!(result.thread_response["thread"]["id"], "thread-1");
        let runtime_status = manager
            .status("cutex-1")
            .expect("runtime status")
            .expect("managed runtime status");
        assert_eq!(
            runtime_status.thread_status,
            Some(json!({ "type": "idle" }))
        );
        assert_eq!(
            runtime_status
                .thread_settings
                .as_ref()
                .and_then(|settings| settings.pointer("/activePermissionProfile/id"))
                .and_then(Value::as_str),
            Some(":workspace")
        );
        assert_eq!(
            runtime_status.thread_settings_source.as_deref(),
            Some("thread/resume")
        );
        assert!(!runtime_status.thread_settings_complete);
        assert!(runtime_status.active_turn_observed_at.is_some());
        assert!(runtime_status.thread_status_observed_at.is_some());
        assert!(runtime_status.thread_settings_observed_at.is_some());
        assert!(runtime_status.resume_snapshot_observed_at.is_some());
        assert_eq!(
            runtime_status.runtime_workspace_roots,
            Some(json!(["/workspace", "/shared"]))
        );
        assert_eq!(
            runtime_status.instruction_sources,
            Some(json!(["/workspace/AGENTS.md"]))
        );
        manager
            .note_active_turn("cutex-1", Some("turn-submitted".to_string()))
            .expect("record submitted turn");
        let submitted_status = manager
            .status("cutex-1")
            .expect("submitted runtime status")
            .expect("managed submitted runtime status");
        assert_eq!(
            submitted_status.active_turn_id.as_deref(),
            Some("turn-submitted")
        );
        assert!(submitted_status.active_turn_observed_at.is_some());
        let (session_id, launched_profile, event) = event_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("receive forwarded event");
        assert_eq!(session_id, "cutex-1");
        assert_eq!(launched_profile.as_deref(), Some("profile-a"));
        assert!(matches!(
            event,
            AppServerEvent::Notification(notification)
                if notification.method == "future/native/event"
        ));
        let read = manager
            .commands("cutex-1")
            .expect("managed commands")
            .thread_read(&ThreadReadParams {
                thread_id: "thread-1".to_string(),
                include_turns: false,
            })
            .expect("thread/read");
        assert_eq!(read["thread"]["id"], "thread-1");
        // Make the former premature-close race deterministic in this test.
        let inventory = manager.handle("cutex-1").unwrap()
            .request("thread/loaded/list", json!({"cursor":null}))
            .expect("background inventory after foreground read");
        assert_eq!(inventory["data"], json!([]));
        assert!(
            manager
                .status("cutex-1")
                .expect("runtime status")
                .expect("connected runtime")
                .connected
        );
        let bus = Arc::new(EmptyRuntimeAgentBus::default());
        let bridge_options = AppServerAgentBusBridgeOptions::new(
            AgentBusRegisterRequest {
                id: "runtime-1".to_string(),
                name: "agent".to_string(),
                base_name: Some("agent".to_string()),
                thread_name: None,
                path_key: None,
                session_id: Some("thread-1".to_string()),
                profile: "profile".to_string(),
                cwd: "/tmp".to_string(),
                pid: 42,
                host_id: Some("host".to_string()),
                groups: Vec::new(),
                registration_class: AgentRegistrationClass::Persistent,
            },
            "thread-1",
        );
        let bridge_status = manager
            .start_agent_bus_bridge("cutex-1", bus.clone(), bridge_options.clone())
            .expect("start agent-bus bridge");
        assert!(bridge_status.registered);
        assert_eq!(bus.registrations.load(Ordering::SeqCst), 1);
        assert!(
            manager
                .agent_bus_status("cutex-1")
                .expect("agent-bus status")
                .expect("running bridge")
                .running
        );
        assert!(manager
            .start_agent_bus_bridge("cutex-1", bus.clone(), bridge_options)
            .is_err());
        assert_eq!(bus.registrations.load(Ordering::SeqCst), 1);
        assert!(manager.disconnect("cutex-1").expect("disconnect runtime"));
        assert!(manager
            .agent_bus_status("cutex-1")
            .expect("agent-bus status")
            .is_none());

        server.join().expect("server thread");
        let journal = fs::read_to_string(&journal_path).expect("read diagnostic journal");
        assert!(journal.contains("future/native/event"));
        assert!(!journal.contains("voice-canary") && !journal.contains("thread/realtime/"));
        let _ = fs::remove_file(socket_path);
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[cfg(unix)]
    #[test]
    fn manager_appends_launch_augmentation_to_effective_native_config() {
        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept client");
            let mut socket = tungstenite::accept(stream).expect("accept websocket");
            initialize_test_connection(&mut socket);
            let read = read_json(&mut socket);
            assert_eq!(read["method"], "config/read");
            assert_eq!(read["params"]["cwd"], "/work");
            write_json(
                &mut socket,
                json!({
                    "id": read["id"].clone(),
                    "result": {
                        "config": {
                            "developer_instructions": "Profile says: be terse.",
                            "sandbox_workspace_write": { "writable_roots": ["/extra"] }
                        },
                        "origins": {}
                    }
                }),
            );
            let start = read_json(&mut socket);
            assert_eq!(start["method"], "thread/start");
            let instructions = start["params"]["developerInstructions"]
                .as_str()
                .expect("developer instructions");
            assert!(instructions.starts_with("Profile says: be terse.\n\n# File references"));
            assert!(instructions.contains("# Memory"));
            assert_eq!(
                start["params"]["runtimeWorkspaceRoots"],
                json!(["/work", "/extra", "/mem"])
            );
            assert!(start["params"].get("launchAugmentation").is_none());
            write_json(
                &mut socket,
                json!({
                    "id": start["id"].clone(),
                    "result": {
                        "thread": { "id": "thread-aug", "status": { "type": "idle" } },
                        "model": "gpt-test"
                    }
                }),
            );
            let _ = socket.read();
        });
        let scope = crate::memory::ProjectMemoryScope {
            project_id: crate::agent_management::ProjectId::new("proj").unwrap(),
            dir: std::path::PathBuf::from("/mem"),
        };
        let manager = AppServerRuntimeManager::without_event_sink();
        manager
            .connect_endpoint(
                "cutex-aug",
                AppServerEndpoint::UnixSocket {
                    socket_path: socket_path.clone(),
                },
                directory.join("native-events.jsonl").display().to_string(),
                AppServerSchemaIdentity {
                    version: "test-schema".to_string(),
                    sha256: "test-schema-sha256".to_string(),
                },
                ThreadBootstrap::Start(ThreadStartParams {
                    cwd: Some(std::path::PathBuf::from("/work")),
                    launch_augmentation: Some(crate::memory::LaunchAugmentation {
                        native_subagent: None,
                        harness: None,
                        memory: Some(crate::memory::LaunchMemoryContext {
                            enabled: true,
                            index_snapshot: None,
                            instructions: crate::memory::render_memory_instructions(&scope, None),
                            scope,
                            project_workspace_root: None,
                        }),
                    }),
                    ..Default::default()
                }),
                1,
                "host",
                None,
            )
            .expect("start augmented thread");
        assert!(manager.disconnect("cutex-aug").expect("disconnect"));
        server.join().expect("server thread");
        let _ = fs::remove_file(socket_path);
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[cfg(unix)]
    #[test]
    fn manager_starts_one_new_thread_without_resume() {
        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept client");
            let mut socket = tungstenite::accept(stream).expect("accept websocket");
            initialize_test_connection(&mut socket);
            let start = read_json(&mut socket);
            assert_eq!(start["method"], "thread/start");
            assert!(start["params"].get("threadId").is_none());
            assert_eq!(start["params"]["sessionStartSource"], "startup");
            write_json(
                &mut socket,
                json!({
                    "id": start["id"].clone(),
                    "result": {
                        "thread": { "id": "thread-new", "status": { "type": "idle" } },
                        "model": "gpt-test"
                    }
                }),
            );
            let _ = socket.read();
        });
        let manager = AppServerRuntimeManager::without_event_sink();
        let result = manager
            .connect_endpoint(
                "cutex-new",
                AppServerEndpoint::UnixSocket {
                    socket_path: socket_path.clone(),
                },
                directory.join("native-events.jsonl").display().to_string(),
                AppServerSchemaIdentity {
                    version: "test-schema".to_string(),
                    sha256: "test-schema-sha256".to_string(),
                },
                ThreadBootstrap::Start(ThreadStartParams {
                    session_start_source: Some("startup".to_string()),
                    ..Default::default()
                }),
                1,
                "host",
                Some("release".to_string()),
            )
            .expect("start new managed thread");
        assert_eq!(result.thread_id, "thread-new");
        let status = manager
            .status("cutex-new")
            .expect("status")
            .expect("connected runtime");
        assert_eq!(status.thread_id, "thread-new");
        assert_eq!(
            status.thread_settings_source.as_deref(),
            Some("thread/start")
        );
        assert!(manager.disconnect("cutex-new").expect("disconnect"));
        server.join().expect("server thread");
        let _ = fs::remove_file(socket_path);
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    // The public status prefers a terminal transport reason. Verify the sink
    // error in the worker's retained status and independently prove every
    // command path is closed, rather than requiring one public error string.
    #[cfg(unix)]
    fn assert_terminal_sink_failure(manager: &AppServerRuntimeManager, expected: &str) {
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            let (retained, alive, handle) = {
                let runtimes = manager.runtimes.lock().expect("runtime map");
                let runtime = runtimes.get("cutex-1").expect("managed runtime");
                let retained = runtime.status.lock().expect("retained status").clone();
                (retained, runtime.runtime_alive.load(Ordering::Acquire), runtime.handle.clone())
            };
            let before = handle.disconnect_reason();
            let public = manager.status("cutex-1").expect("status").expect("runtime");
            let after = handle.disconnect_reason();
            if !alive && !retained.connected
                && retained.last_error.as_deref().is_some_and(|error| error.contains(expected))
                && before == after
            {
                assert!(!public.connected, "public status reopened a failed runtime");
                assert_eq!(public.last_error, after.clone().or(retained.last_error.clone()));
                assert!(manager.commands("cutex-1").is_err(), "commands remained available");
                assert!(manager.handle("cutex-1").is_err(), "handle remained available");
                assert!(manager.handle_for_generation("cutex-1", 1).is_err(),
                    "generation-specific handle remained available");
                eprintln!("sink-failure evidence: connected={} worker_alive={} retained={:?} public={:?} transport={:?}; commands/handle/exact-handle rejected",
                    public.connected, alive, retained.last_error, public.last_error, after);
                break;
            }
            assert!(std::time::Instant::now() < deadline,
                "sink failure did not close worker: retained={retained:?}, public={public:?}, alive={alive}");
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[cfg(unix)]
    #[test]
    fn durable_event_sink_failure_disconnects_runtime_and_stops_consumption() {
        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept client");
            let mut socket = tungstenite::accept(stream).expect("accept websocket");
            initialize_test_connection(&mut socket);
            let resume = read_json(&mut socket);
            write_json(
                &mut socket,
                json!({ "id": resume["id"].clone(), "result": { "thread": { "id": "thread-1" } } }),
            );
            write_json(
                &mut socket,
                json!({ "method": "item/started", "params": { "threadId": "thread-1", "item": { "id": "item-1", "type": "reasoning" } } }),
            );
            let _ = socket.read();
        });

        let sink_calls = Arc::new(AtomicUsize::new(0));
        let sink_calls_for_handler = sink_calls.clone();
        let manager = AppServerRuntimeManager::new(Arc::new(
            move |_: &AppServerRuntimeEventContext, _: &AppServerEvent| {
                sink_calls_for_handler.fetch_add(1, Ordering::SeqCst);
                anyhow::bail!("canonical event repository unavailable")
            },
        ));
        manager
            .connect_endpoint(
                "cutex-1",
                AppServerEndpoint::UnixSocket {
                    socket_path: socket_path.clone(),
                },
                directory.join("native-events.jsonl").display().to_string(),
                AppServerSchemaIdentity {
                    version: "test-schema".to_string(),
                    sha256: "test-schema-sha256".to_string(),
                },
                ThreadBootstrap::Resume(ThreadResumeParams {
                    thread_id: "thread-1".to_string(),
                    ..Default::default()
                }),
                1,
                "host",
                None,
            )
            .expect("connect managed runtime");

        assert_terminal_sink_failure(&manager, "canonical event repository unavailable");
        assert_eq!(sink_calls.load(Ordering::SeqCst), 1);
        assert!(manager.disconnect("cutex-1").expect("disconnect runtime"));

        server.join().expect("server thread");
        let _ = fs::remove_file(socket_path);
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[cfg(unix)]
    #[test]
    fn event_worker_keeps_transport_disconnects_fatal_when_the_sink_errors() {
        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept client");
            let mut socket = tungstenite::accept(stream).expect("accept websocket");
            initialize_test_connection(&mut socket);
            let resume = read_json(&mut socket);
            write_json(
                &mut socket,
                json!({ "id": resume["id"].clone(), "result": { "thread": { "id": "thread-1" } } }),
            );
        });

        let sink_events = Arc::new(Mutex::new(Vec::new()));
        let sink_events_for_handler = sink_events.clone();
        let manager = AppServerRuntimeManager::new(Arc::new(
            move |_: &AppServerRuntimeEventContext, event: &AppServerEvent| {
                sink_events_for_handler
                    .lock()
                    .expect("sink event lock")
                    .push(event.clone());
                anyhow::bail!("reject disconnected sink event")
            },
        ));
        manager
            .connect_endpoint(
                "cutex-1",
                AppServerEndpoint::UnixSocket {
                    socket_path: socket_path.clone(),
                },
                directory.join("native-events.jsonl").display().to_string(),
                AppServerSchemaIdentity {
                    version: "test-schema".to_string(),
                    sha256: "test-schema-sha256".to_string(),
                },
                ThreadBootstrap::Resume(ThreadResumeParams {
                    thread_id: "thread-1".to_string(),
                    ..Default::default()
                }),
                1,
                "host",
                None,
            )
            .expect("connect managed runtime");

        assert_terminal_sink_failure(&manager, "reject disconnected sink event");
        assert!(matches!(
            sink_events.lock().expect("sink event lock").as_slice(),
            [AppServerEvent::Disconnected { .. }]
        ));
        assert!(manager.disconnect("cutex-1").expect("disconnect runtime"));

        server.join().expect("server thread");
        let _ = fs::remove_file(socket_path);
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[cfg(unix)]
    #[test]
    fn manager_replaces_a_disconnected_runtime() {
        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let (close_first_tx, close_first_rx) = mpsc::channel();
        let server = thread::spawn(move || {
            for connection_index in 0..2 {
                let (stream, _) = listener.accept().expect("accept client");
                let mut socket = tungstenite::accept(stream).expect("accept websocket");
                initialize_test_connection(&mut socket);
                let resume = read_json(&mut socket);
                write_json(
                    &mut socket,
                    json!({
                        "id": resume["id"].clone(),
                        "result": { "thread": { "id": "thread-1" } }
                    }),
                );
                if connection_index == 0 {
                    close_first_rx
                        .recv_timeout(Duration::from_secs(2))
                        .expect("wait for first bridge registration");
                    socket.close(None).expect("close first connection");
                } else {
                    let _ = socket.read();
                }
            }
        });

        let manager = AppServerRuntimeManager::without_event_sink();
        let endpoint = AppServerEndpoint::UnixSocket {
            socket_path: socket_path.clone(),
        };
        let journal_path = directory.join("native-events.jsonl");
        let schema = AppServerSchemaIdentity {
            version: "test-schema".to_string(),
            sha256: "test-schema-sha256".to_string(),
        };
        let resume = ThreadResumeParams {
            thread_id: "thread-1".to_string(),
            ..Default::default()
        };
        manager
            .connect_endpoint(
                "cutex-1",
                endpoint.clone(),
                journal_path.display().to_string(),
                schema.clone(),
                ThreadBootstrap::Resume(resume.clone()),
                1,
                "host",
                None,
            )
            .expect("connect first runtime");

        let bus = Arc::new(EmptyRuntimeAgentBus::default());
        let bridge_options = AppServerAgentBusBridgeOptions::new(
            AgentBusRegisterRequest {
                id: "runtime-1".to_string(),
                name: "agent".to_string(),
                base_name: Some("agent".to_string()),
                thread_name: None,
                path_key: None,
                session_id: Some("thread-1".to_string()),
                profile: "profile-a".to_string(),
                cwd: "/tmp".to_string(),
                pid: 42,
                host_id: Some("host".to_string()),
                groups: Vec::new(),
                registration_class: AgentRegistrationClass::Persistent,
            },
            "thread-1",
        );
        manager
            .start_agent_bus_bridge("cutex-1", bus.clone(), bridge_options.clone())
            .expect("start first agent-bus bridge");
        assert_eq!(bus.registrations.load(Ordering::SeqCst), 1);
        close_first_tx
            .send(())
            .expect("signal first connection shutdown");

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            let disconnected = manager
                .status("cutex-1")
                .expect("runtime status")
                .is_some_and(|status| !status.connected);
            if disconnected {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "runtime did not observe the closed connection"
            );
            thread::sleep(Duration::from_millis(10));
        }
        assert!(manager.commands("cutex-1").is_err());

        manager
            .connect_endpoint(
                "cutex-1",
                endpoint,
                journal_path.display().to_string(),
                schema,
                ThreadBootstrap::Resume(resume),
                1,
                "host",
                None,
            )
            .expect("reconnect same-generation runtime");
        assert!(
            manager
                .status("cutex-1")
                .expect("runtime status")
                .expect("connected runtime")
                .connected
        );
        assert!(manager.handle_for_generation("cutex-1", 1).is_ok());
        manager
            .start_agent_bus_bridge("cutex-1", bus.clone(), bridge_options)
            .expect("restore same-generation agent-bus bridge");
        assert_eq!(bus.registrations.load(Ordering::SeqCst), 2);
        assert!(manager.disconnect("cutex-1").expect("disconnect runtime"));

        server.join().expect("server thread");
        let _ = fs::remove_file(socket_path);
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    /// r273.1 O1: Management adopted an Agent-Bus-launched runtime
    /// (generation 1); the Bus took it offline (the native exits, this
    /// connection drops) and brought it online again (generation 2). The dead
    /// generation-1 entry stays in this manager until something replaces it;
    /// it must not count as "this process already holds the runtime", or the
    /// late-adoption observer never adopts generation 2 and Management keeps
    /// reporting the agent offline.
    #[cfg(unix)]
    #[test]
    fn a_dead_older_generation_entry_does_not_block_late_adoption_of_a_relaunch() {
        use crate::app_server::late_adoption::{local_connection_covers, LateAdoptionPlanner, RuntimeOccurrence, SETTLE};
        let directory = short_socket_test_directory();
        let socket_path = directory.join("a.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let server = thread::spawn(move || {
            for generation in 1..=2 {
                let (stream, _) = listener.accept().expect("accept client");
                let mut socket = tungstenite::accept(stream).expect("accept websocket");
                initialize_test_connection(&mut socket);
                let resume = read_json(&mut socket);
                write_json(
                    &mut socket,
                    json!({"id": resume["id"].clone(), "result": {"thread": {"id": "thread-1"}}}),
                );
                if generation == 1 {
                    // The Bus stops the generation-1 native (offline).
                    socket.close(None).expect("close generation 1");
                } else {
                    let _ = socket.read();
                }
            }
        });
        let manager = AppServerRuntimeManager::without_event_sink();
        let endpoint = AppServerEndpoint::UnixSocket { socket_path: socket_path.clone() };
        let journal = directory.join("native-events.jsonl").display().to_string();
        let schema = AppServerSchemaIdentity {
            version: "test-schema".to_string(),
            sha256: "test-schema-sha256".to_string(),
        };
        let resume = ThreadResumeParams { thread_id: "thread-1".to_string(), ..Default::default() };
        let connect = |generation| {
            manager.connect_endpoint(
                "cutex-o1", endpoint.clone(), journal.clone(), schema.clone(),
                ThreadBootstrap::Resume(resume.clone()), generation, "host", None,
            )
        };
        connect(1).expect("adopt generation 1");
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while manager.status("cutex-o1").unwrap().is_some_and(|status| status.connected) {
            assert!(std::time::Instant::now() < deadline, "generation 1 never dropped");
            thread::sleep(Duration::from_millis(10));
        }
        // What the observer asks of this process for the durable occurrence.
        let local = |manager: &AppServerRuntimeManager| {
            manager.status("cutex-o1").unwrap().map(|status| (status.connected, status.runtime_generation))
        };
        assert_eq!(local(&manager), Some((false, 1)), "the dead entry stays until replaced");
        let occurrence = |generation| RuntimeOccurrence {
            cutex_session_id: "cutex-o1".into(),
            runtime_generation: generation,
            pid: 4242,
            started_at: "2026-11-02T00:00:00Z".into(),
            runtime_agent_id: "stock.o1".into(),
        };
        // r274: a dead entry of the same generation no longer covers it either.
        assert!(!local_connection_covers(local(&manager), &occurrence(1)), "same generation, dead");
        let relaunched = occurrence(2);
        assert!(!local_connection_covers(local(&manager), &relaunched));
        let mut planner = LateAdoptionPlanner::default();
        let start = std::time::Instant::now();
        let known = |o: &RuntimeOccurrence| local_connection_covers(local(&manager), o);
        assert!(planner.plan(vec![relaunched.clone()], start, known).is_empty(), "settling");
        assert_eq!(planner.plan(vec![relaunched.clone()], start + SETTLE, known), vec![relaunched.clone()]);
        // Adoption replaces the dead entry; afterwards the observer stops.
        connect(2).expect("adopt generation 2");
        assert_eq!(local(&manager), Some((true, 2)));
        assert!(manager.handle_for_generation("cutex-o1", 2).is_ok());
        planner.adopted(&relaunched, start + SETTLE);
        assert!(planner.plan(vec![relaunched.clone()], start + SETTLE * 2, known).is_empty());
        assert!(manager.disconnect("cutex-o1").expect("disconnect"));
        server.join().expect("server thread");
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    /// r274: the observation link to a live runtime drops while the runtime
    /// (same binding, same generation) lives on. The drop is announced to the
    /// late-adoption observer (no store change needed), the dead entry no
    /// longer covers the occurrence, and reconnecting the same generation
    /// replaces it; a live entry is left alone.
    #[test]
    fn a_dropped_same_generation_link_is_announced_and_reconnectable() {
        use crate::app_server::late_adoption::{connection_losses, local_connection_covers, RuntimeOccurrence};
        use std::net::TcpListener;
        fn read_text<S: std::io::Read + std::io::Write>(socket: &mut tungstenite::WebSocket<S>) -> Value {
            loop {
                match socket.read().expect("read websocket") {
                    tungstenite::Message::Text(text) => return serde_json::from_str(text.as_ref()).expect("json"),
                    tungstenite::Message::Ping(payload) => socket.send(tungstenite::Message::Pong(payload)).expect("pong"),
                    message => panic!("unexpected websocket message: {message:?}"),
                }
            }
        }
        fn write_text<S: std::io::Read + std::io::Write>(socket: &mut tungstenite::WebSocket<S>, value: Value) {
            socket.send(tungstenite::Message::Text(value.to_string().into())).expect("write websocket");
        }
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let url = format!("ws://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let server = thread::spawn(move || {
            for link in 1..=2 {
                let (stream, _) = listener.accept().expect("accept client");
                let mut socket = tungstenite::accept(stream).expect("accept websocket");
                let initialize = read_text(&mut socket);
                write_text(&mut socket, json!({"id": initialize["id"].clone(), "result": {"userAgent": "test"}}));
                assert_eq!(read_text(&mut socket)["method"], "initialized");
                let resume = read_text(&mut socket);
                write_text(&mut socket, json!({"id": resume["id"].clone(), "result": {"thread": {"id": "thread-1"}}}));
                if link == 1 {
                    // The link drops; the runtime itself stays up.
                    socket.close(None).expect("close link 1");
                    let _ = socket.flush();
                } else {
                    let _ = socket.read();
                }
            }
        });
        let directory = std::env::temp_dir().join(format!("cx-r274-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]));
        fs::create_dir_all(&directory).expect("create test directory");
        let manager = AppServerRuntimeManager::without_event_sink();
        let endpoint = AppServerEndpoint::LoopbackWebSocket { url, bearer_token: None };
        let journal = directory.join("native-events.jsonl").display().to_string();
        let schema = AppServerSchemaIdentity { version: "test-schema".into(), sha256: "test-schema-sha256".into() };
        let resume = ThreadResumeParams { thread_id: "thread-1".to_string(), ..Default::default() };
        let session = format!("cutex-r274-{}", uuid::Uuid::new_v4().simple());
        let connect = || {
            manager.connect_endpoint(
                &session, endpoint.clone(), journal.clone(), schema.clone(),
                ThreadBootstrap::Resume(resume.clone()), 1, "host", None,
            )
        };
        let local = || manager.status(&session).unwrap().map(|status| (status.connected, status.runtime_generation));
        let occurrence = RuntimeOccurrence {
            cutex_session_id: session.clone(),
            runtime_generation: 1,
            pid: 4242,
            started_at: "2026-11-02T00:00:00Z".into(),
            runtime_agent_id: "stock.r274".into(),
        };
        let losses = connection_losses();
        connect().expect("connect link 1");
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while local() != Some((false, 1)) {
            assert!(std::time::Instant::now() < deadline, "link 1 never dropped: {:?}", local());
            thread::sleep(Duration::from_millis(10));
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while connection_losses() == losses {
            assert!(std::time::Instant::now() < deadline, "the drop was not announced");
            thread::sleep(Duration::from_millis(10));
        }
        assert!(!local_connection_covers(local(), &occurrence), "a dead same-generation entry does not cover");
        connect().expect("reconnect the same generation");
        assert_eq!(local(), Some((true, 1)), "the dead entry was replaced");
        assert!(local_connection_covers(local(), &occurrence), "a live entry: no churn");
        assert!(manager.disconnect(&session).expect("disconnect"));
        server.join().expect("server thread");
        let _ = fs::remove_dir_all(directory);
    }

    fn foreground_status(session: &str) -> Arc<Mutex<AppServerManagedRuntimeStatus>> {
        Arc::new(Mutex::new(AppServerManagedRuntimeStatus {
            claude_diagnostics: None,
            background_work: Default::default(),
            cutex_session_id: session.to_owned(),
            thread_id: "thread-1".to_string(),
            runtime_generation: 1,
            connected: true,
            active_turn_id: None,
            active_turn_observed_at: None,
            thread_status: Some(json!({ "type": "idle" })),
            thread_status_observed_at: None,
            thread_settings: Some(thread_settings_from_resume_response(
                &json!({ "model": "gpt-6.2-astra" }),
            )),
            thread_settings_source: Some("thread/resume".to_string()),
            thread_settings_complete: false,
            thread_settings_observed_at: None,
            runtime_workspace_roots: None,
            instruction_sources: None,
            resume_snapshot_observed_at: None,
            work: Default::default(),
            event_method_counts: HashMap::new(),
            same_service_context_v1: false,
            initialized_user_agent: None,
            last_event_at: None,
            last_error: None,
        }))
    }

    fn work_event(status: &Arc<Mutex<AppServerManagedRuntimeStatus>>, method: &str, params: Value) {
        observe_test_notification(status, method, params);
    }

    #[test]
    fn foreground_evidence_excludes_child_threads_background_and_interrupted_generation() {
        use super::super::work_state::WorkState::*;
        let status = foreground_status("foreground-child");
        let state = || status.lock().unwrap().work_state();
        work_event(&status, "thread/status/changed", json!({"threadId":"thread-1","status":"idle"}));
        status.lock().unwrap().background_work = Some(crate::app_server::background_work::BackgroundWork {
            running: true, terminals: 1, subagents: 1, ..Default::default()
        });
        work_event(&status, "turn/started", json!({"threadId":"child","turn":{"id":"child-turn"}}));
        assert_eq!(state(), Idle);
        work_event(&status, "turn/started", json!({"threadId":"thread-1","turn":{"id":"a"}}));
        assert_eq!(state(), Unknown, "a turn identity is not generation");
        for (thread, turn) in [("child","a"), ("thread-1","previous")] {
            work_event(&status, "item/agentMessage/delta", json!({"threadId":thread,"turnId":turn,"delta":"x"}));
        }
        assert_eq!(state(), Unknown);
        work_event(&status, "item/reasoning/textDelta", json!({"threadId":"thread-1","turnId":"a","delta":"x"}));
        assert_eq!(state(), Generating);
        for (method, payload) in [
            ("turn/started", json!({"threadId":"thread-1","agentId":"child","turn":{"id":"other"}})),
            ("turn/completed", json!({"threadId":"thread-1","agentId":"child","turn":{"id":"a"}})),
            ("thread/status/changed", json!({"threadId":"thread-1","agentId":"child","status":"idle"})),
        ] {
            work_event(&status, method, payload);
            assert_eq!(state(), Generating, "{method}");
        }
        work_event(&status, "turn/completed", json!({"threadId":"thread-1","turn":{"id":"previous"}}));
        assert_eq!(state(), Generating);
        work_event(&status, "thread/status/changed", json!({"threadId":"thread-1","status":"idle"}));
        assert_eq!(state(), Idle, "idle status reconciles a lost completion");
        assert!(status.lock().unwrap().active_turn_id.is_none());
    }

    #[test]
    fn completed_turn_beats_stale_active_status_and_late_start_response() {
        use super::super::work_state::WorkState::*;
        let status = foreground_status("foreground-stale");
        let fence = TurnReplyFence { status: status.clone(), revision: 0 };
        work_event(&status, "thread/status/changed", json!({"threadId":"thread-1","status":{"type":"active"}}));
        work_event(&status, "turn/started", json!({"threadId":"thread-1","turn":{"id":"a"}}));
        work_event(&status, "turn/completed", json!({"threadId":"thread-1","turn":{"id":"a"}}));
        fence.note("a");
        work_event(&status, "turn/started", json!({"threadId":"thread-1","turn":{"id":"a"}}));
        let mut observed = status.lock().unwrap();
        assert_eq!(observed.work_state(), Idle);
        assert!(observed.active_turn_id.is_none());
        observed.connected = false;
        assert_eq!(observed.work_state(), Unknown);
    }

    #[test]
    fn held_requires_live_matching_gate_and_does_not_hide_a_parallel_tool() {
        use super::super::work_state::WorkState::*;
        let status = foreground_status("foreground-gate");
        let pause = json!({"phase":"paused","at":"toolBoundary","toolGate":true,
            "held":[{"turnId":"a","callId":"wait"}]});
        let state = || status.lock().unwrap().work_state_for_pause(&pause);
        work_event(&status, "turn/started", json!({"threadId":"thread-1","turn":{"id":"a"}}));
        assert_eq!(state(), Unknown, "persisted pause from an earlier connection");
        let gate = |id: &str| json!({"threadId":"thread-1","held":true,
            "waiting":[{"turnId":"a","callId":id,"tool":"Read"}]});
        work_event(&status, "thread/toolGate/changed", gate("different"));
        assert_eq!(state(), Unknown);
        let mut child = gate("wait");
        child["waiting"][0]["agentId"] = json!("child");
        work_event(&status, "claude/toolGate/changed", child);
        assert_eq!(state(), Unknown);
        let tool = |id: &str| json!({"threadId":"thread-1","turnId":"a",
            "item":{"id":id,"type":"commandExecution","status":"inProgress","processId":"42"}});
        work_event(&status, "item/started", tool("one"));
        work_event(&status, "item/started", tool("two"));
        work_event(&status, "thread/toolGate/changed", gate("wait"));
        assert_eq!(state(), ToolExecuting);
        work_event(&status, "item/completed", tool("one"));
        assert_eq!(state(), ToolExecuting);
        work_event(&status, "item/completed", tool("two"));
        assert_eq!(state(), Held);
        work_event(&status, "thread/toolGate/changed", json!({"threadId":"thread-1","held":false,"waiting":[]}));
        assert_eq!(state(), Unknown);
        work_event(&status, "turn/completed", json!({"threadId":"thread-1","turn":{"id":"a"}}));
        assert_eq!(state(), Idle);
    }

    #[test]
    fn claude_input_wait_and_child_cards_are_not_executing_tools() {
        use super::super::work_state::WorkState::*;
        let status = foreground_status("foreground-claude");
        let state = || status.lock().unwrap().work_state();
        work_event(&status, "turn/started", json!({"threadId":"thread-1","turn":{"id":"a"}}));
        let tool = |name: &str| json!({"threadId":"thread-1","turnId":"a","item":{
            "id":name,"type":"dynamicToolCall","namespace":"claude","tool":name,"status":"inProgress"}});
        for name in ["AskUserQuestion", "Agent", "Task"] {
            work_event(&status, "item/started", tool(name));
            assert_eq!(state(), Unknown, "{name}");
        }
        work_event(&status, "item/started", tool("Read"));
        assert_eq!(state(), ToolExecuting);
        work_event(&status, "item/completed", tool("Read"));
        assert_eq!(state(), Unknown);
        work_event(&status, "turn/completed", json!({"threadId":"thread-1","turn":{"id":"a"}}));
        assert_eq!(state(), Idle);
    }

    #[test]
    fn unlaunched_tool_and_unknown_observation_are_never_execution_proof() {
        use super::super::work_state::WorkState::*;
        let status = foreground_status("foreground-command");
        let state = || status.lock().unwrap().work_state();
        work_event(&status, "turn/started", json!({"threadId":"thread-1","turn":{"id":"a"}}));
        work_event(&status, "item/started", json!({"threadId":"thread-1","turnId":"a",
            "item":{"type":"commandExecution","status":"inProgress","id":"cmd"}}));
        assert_eq!(state(), Unknown);
        work_event(&status, "thread/toolGate/changed", json!({"threadId":"thread-1","held":true,
            "waiting":[{"turnId":"a","callId":"other","tool":"Read"}]}));
        assert_eq!(state(), Unknown, "the pending command is not covered by the gate");
        work_event(&status, "item/commandExecution/outputDelta",
            json!({"threadId":"thread-1","turnId":"a","itemId":"cmd","delta":"output"}));
        assert_eq!(state(), ToolExecuting);
        work_event(&status, "item/agentMessage/delta", json!({"threadId":"thread-1","turnId":"a","delta":"x"}));
        work_event(&status, "item/completed", json!({"threadId":"thread-1","turnId":"a",
            "item":{"type":"commandExecution","status":"completed","id":"cmd"}}));
        assert_eq!(state(), Generating);
        work_event(&status, "thread/toolGate/changed", json!({"threadId":"thread-1","held":true,
            "waiting":[{"turnId":"a","callId":"other","tool":"Read"}]}));
        assert_eq!(state(), Generating, "a gate does not conceal concurrent generation");
        work_event(&status, "turn/completed", json!({"threadId":"thread-1","turn":{"id":"a"}}));
    }

    #[test]
    fn recovered_turn_preserves_attention_without_proving_work_or_a_safe_gate() {
        use super::super::work_state::WorkState::*;
        for inline in [true, false] {
            let row = json!({"id":"a","status":"inProgress"});
            let mut thread = json!({"thread":{"id":"thread-1","status":"active"}});
            if inline { thread["initialTurnsPage"] = json!({"data":[row]}); }
            let mut work = super::super::work_state::WorkEvidence::bootstrap(&thread);
            let active = recover_active_turn(&thread, "thread-1", &mut work, &mut |_, _| {
                assert!(!inline);
                Ok(json!({"data":[row]}))
            });
            let status = foreground_status("foreground-reconnect");
            {
                let mut s = status.lock().unwrap();
                s.active_turn_id = active;
                s.work = work;
                assert!(s.observed_foreground_turn());
                assert_eq!(s.work_state(), Unknown);
                assert!(!s.short_work_gap(), "recovery alone is not work");
            }
            work_event(&status, "item/agentMessage/delta", json!({"threadId":"thread-1","turnId":"a","delta":"x"}));
            assert_eq!(status.lock().unwrap().work_state(), Generating);
            work_event(&status, "item/completed", json!({"threadId":"thread-1","turnId":"a",
                "item":{"type":"agentMessage","id":"m"}}));
            assert!(status.lock().unwrap().observed_foreground_turn());
            assert!(status.lock().unwrap().short_work_gap());
            work_event(&status, "thread/toolGate/changed", json!({"threadId":"thread-1","held":true,
                "waiting":[{"turnId":"a","callId":"wait","tool":"Read"}]}));
            assert_eq!(status.lock().unwrap().work_state(), Unknown, "no observation of turn start");
            assert!(!status.lock().unwrap().short_work_gap());
            work_event(&status, "turn/completed", json!({"threadId":"thread-1","turn":{"id":"a"}}));
            assert!(!status.lock().unwrap().observed_foreground_turn());
        }
    }

    #[test]
    fn reconnect_system_error_needs_latest_terminal_evidence() {
        use super::super::work_state::WorkState::*;
        for (latest, expected) in [
            (json!({"id":"new","status":"failed"}), Idle),
            (json!({"id":"new","status":"inProgress"}), Unknown),
            (json!({"status":"completed"}), Unknown),
            (Value::Null, Unknown),
        ] {
            let thread = json!({"thread":{"id":"t","status":{"type":"systemError"}},
                "initialTurnsPage":{"data":[latest,{"id":"old","status":"completed"}]}});
            let mut work = super::super::work_state::WorkEvidence::bootstrap(&thread);
            assert!(recover_active_turn(&thread, "t", &mut work, &mut |_, _| panic!("extra read")).is_none());
            let mut s = foreground_status("foreground-system-error").lock().unwrap().clone();
            s.work = work;
            assert_eq!(s.work_state(), expected);
        }
    }

    #[test]
    fn recovery_ignores_historical_in_progress_and_rechecks_stale_thread_status() {
        let thread = json!({"thread":{"status":"active","turns":[
            {"id":"old","status":"inProgress"},{"id":"latest","status":"completed"}]}});
        let mut work = super::super::work_state::WorkEvidence::bootstrap(&thread);
        let turn = recover_active_turn(&thread, "t", &mut work, &mut |_, _| {
            Ok(json!({"data":[{"id":"latest","status":"completed"}]}))
        });
        assert!(turn.is_none());
        let mut s = foreground_status("foreground-history").lock().unwrap().clone();
        s.work = work;
        assert_eq!(s.work_state(), super::super::work_state::WorkState::Idle);
        let page = json!({"thread":{"status":"active"},"initialTurnsPage":{"data":[
            {"id":"new","status":"inProgress"},{"id":"old","status":"completed"}]}});
        assert_eq!(active_turn_id_from_thread_response(&page).as_deref(), Some("new"));
    }

    #[test]
    fn native_turn_events_update_active_turn_status() {
        let session = format!("admission-native-events-{}", uuid::Uuid::new_v4());
        let status = foreground_status(&session);
        {
            let startup = status.lock().expect("status lock");
            assert!(!startup.thread_settings_complete);
            assert_eq!(
                startup.image_model_for_occurrence("thread-1", 1),
                Some("gpt-6.2-astra")
            );
            assert_eq!(startup.image_model_for_occurrence("thread-1", 2), None);
            assert_eq!(startup.image_model_for_occurrence("other-thread", 1), None);
            let mut disconnected = startup.clone();
            disconnected.connected = false;
            assert_eq!(disconnected.image_model_for_occurrence("thread-1", 1), None);
        }
        let started = AppServerEvent::Notification(crate::app_server::protocol::RpcNotification {
            method: "turn/started".to_string(),
            params: Some(json!({ "threadId": "thread-1", "turn": { "id": "turn-1" } })),
            raw: Value::Null,
        });
        update_runtime_status_from_event(&status, &started);
        assert_eq!(
            status
                .lock()
                .expect("status lock")
                .active_turn_id
                .as_deref(),
            Some("turn-1")
        );

        crate::management::v2::admission::note_turn(&session, "delivery", None);
        for (thread, turn) in [("child", "child-turn"), ("thread-1", "old-turn")] {
            update_runtime_status_from_event(&status, &AppServerEvent::Notification(crate::app_server::protocol::RpcNotification {
                method: "turn/completed".into(), params: Some(json!({"threadId":thread,"turn":{"id":turn}})), raw: Value::Null,
            }));
            assert_eq!(crate::management::v2::admission::current_turn(&session, &crate::asks::store::AskState::default()).unwrap().kind, "delivery");
            assert!(!crate::management::v2::admission::owner_priority(&session));
        }

        let completed =
            AppServerEvent::Notification(crate::app_server::protocol::RpcNotification {
                method: "turn/completed".to_string(),
                params: Some(json!({ "threadId": "thread-1", "turn": { "id": "turn-1" } })),
                raw: Value::Null,
            });
        update_runtime_status_from_event(&status, &completed);
        assert!(status.lock().expect("status lock").active_turn_id.is_none());
        assert!(crate::management::v2::admission::current_turn(&session, &crate::asks::store::AskState::default()).is_none());
        assert!(crate::management::v2::admission::owner_priority(&session));
        crate::management::v2::admission::owner_started(&session);

        // Sub-agent threads on the same connection never move the bound
        // thread's active turn or status.
        for (method, params) in [
            ("turn/started", json!({ "threadId": "child", "turn": { "id": "child-turn" } })),
            ("thread/status/changed", json!({ "threadId": "child", "status": { "type": "active", "activeFlags": [] } })),
        ] {
            update_runtime_status_from_event(
                &status,
                &AppServerEvent::Notification(crate::app_server::protocol::RpcNotification {
                    method: method.to_string(),
                    params: Some(params),
                    raw: Value::Null,
                }),
            );
        }
        {
            let status = status.lock().expect("status lock");
            assert!(status.active_turn_id.is_none());
            assert_eq!(status.thread_status, Some(json!({ "type": "idle" })));
        }

        // A live thread/revert stops the running turn; clear it even if no
        // turn/completed for it was observed.
        update_runtime_status_from_event(&status, &started);
        let reverted = AppServerEvent::Notification(crate::app_server::protocol::RpcNotification {
            method: "thread/reverted".to_string(),
            params: Some(json!({ "threadId": "thread-1" })),
            raw: Value::Null,
        });
        update_runtime_status_from_event(&status, &reverted);
        assert!(status.lock().expect("status lock").active_turn_id.is_none());

        let status_changed =
            AppServerEvent::Notification(crate::app_server::protocol::RpcNotification {
                method: "thread/status/changed".to_string(),
                params: Some(json!({
                    "threadId": "thread-1",
                    "status": {
                        "type": "active",
                        "activeFlags": ["waitingOnUserInput"]
                    }
                })),
                raw: Value::Null,
            });
        update_runtime_status_from_event(&status, &status_changed);
        assert_eq!(
            status.lock().expect("status lock").thread_status,
            Some(json!({
                "type": "active",
                "activeFlags": ["waitingOnUserInput"]
            }))
        );

        let settings = AppServerEvent::Notification(crate::app_server::protocol::RpcNotification {
            method: "thread/settings/updated".to_string(),
            params: Some(json!({
                "threadId": "thread-1",
                "threadSettings": {
                    "model": "gpt-test",
                    "activePermissionProfile": {"id": ":workspace"}
                }
            })),
            raw: Value::Null,
        });
        update_runtime_status_from_event(&status, &settings);
        assert_eq!(
            status
                .lock()
                .expect("status lock")
                .thread_settings
                .as_ref()
                .and_then(|settings| settings.get("model"))
                .and_then(Value::as_str),
            Some("gpt-test")
        );
        let status = status.lock().expect("status lock");
        assert_eq!(status.image_model_for_occurrence("thread-1", 1), Some("gpt-test"));
        assert_eq!(
            status.thread_settings_source.as_deref(),
            Some("thread/settings/updated")
        );
        assert!(status.thread_settings_complete);
        assert!(status.active_turn_observed_at.is_some());
        assert!(status.thread_status_observed_at.is_some());
        assert!(status.thread_settings_observed_at.is_some());
        // Counts include ignored sub-agent and stale-turn notifications.
        assert_eq!(status.event_method_counts["turn/started"], 3);
        assert_eq!(status.event_method_counts["thread/reverted"], 1);
        assert_eq!(status.event_method_counts["turn/completed"], 3);
        assert_eq!(status.event_method_counts["thread/status/changed"], 2);
        assert_eq!(status.event_method_counts["thread/settings/updated"], 1);
    }

    /// Records what one simulated cutex process journals (its owned events).
    struct RecordingSink {
        ledger: Arc<super::super::single_writer::Ledger>,
        journaled: Arc<Mutex<Vec<Value>>>,
        unowned: Arc<AtomicUsize>,
    }

    impl AppServerRuntimeEventSink for RecordingSink {
        fn handle_event(
            &self,
            _context: &AppServerRuntimeEventContext,
            event: &AppServerEvent,
        ) -> anyhow::Result<()> {
            if let AppServerEvent::Notification(notification) = event {
                self.journaled.lock().unwrap().push(notification.raw.clone());
            }
            Ok(())
        }
        fn event_ledger(&self) -> Option<Arc<super::super::single_writer::Ledger>> {
            Some(self.ledger.clone())
        }
        fn handle_unowned_event(
            &self,
            _context: &AppServerRuntimeEventContext,
            _event: &AppServerEvent,
            _origin: &AppServerHandle,
        ) -> anyhow::Result<()> {
            self.unowned.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    /// The Agent Bus process launched and connected a runtime; Management
    /// adopts it while a turn streams. The app-server sends every event to
    /// both connections; across both workers (delta coalescing included)
    /// each legacy event is journaled exactly once, nothing is lost at the cut,
    /// and the shared diagnostic journal also holds each event once. The
    /// separate live-ingress fixture covers capability-enabled connections.
    #[cfg(unix)]
    #[test]
    fn two_processes_on_one_runtime_journal_each_native_event_once() {
        // Each worker opens the default media store while dispatching events.
        // A sibling test replacing HOME can disconnect a live stream mid-burst.
        if crate::test_support::test_runs_in_private_home(
            "app_server::manager::tests::two_processes_on_one_runtime_journal_each_native_event_once",
        ) {
            return;
        }
        use super::super::single_writer::{Ledger, ProcessIdentity, Role};
        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let subscribers: Arc<Mutex<Vec<WebSocket<std::os::unix::net::UnixStream>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let accepting = subscribers.clone();
        let acceptor = thread::spawn(move || {
            for _ in 0..2 {
                let (stream, _) = listener.accept().expect("accept client");
                let mut socket = tungstenite::accept(stream).expect("accept websocket");
                initialize_test_connection(&mut socket);
                let resume = read_json(&mut socket);
                assert_eq!(resume["method"], "thread/resume");
                // Subscribe before answering, as the app-server does; the
                // emitter holds the lock while it fans one event out.
                let mut subscribers = accepting.lock().unwrap();
                write_json(
                    &mut socket,
                    json!({ "id": resume["id"].clone(), "result": { "thread": { "id": "thread-1", "status": { "type": "active", "activeFlags": [] } } } }),
                );
                let turns = read_json(&mut socket);
                assert_eq!(turns["method"], "thread/turns/list");
                write_json(&mut socket, json!({"id": turns["id"].clone(), "result": {
                    "data": [{"id":"turn-1","status":"inProgress","items":[]}], "nextCursor": null
                }}));
                subscribers.push(socket);
            }
        });
        let expected = Arc::new(Mutex::new(Vec::<(String, i64, String)>::new()));
        let emitted = expected.clone();
        let emitting = subscribers.clone();
        let started = Arc::new(AtomicBool::new(false));
        let start_emitting = started.clone();
        // Anchor adoption to the stream, not the scheduler. Even a slow
        // connection must leave traffic before AND after the handoff margin.
        let (prefix_tx, prefix_rx) = std::sync::mpsc::channel();
        let (connected_tx, connected_rx) = std::sync::mpsc::channel::<std::time::Instant>();
        let emitter = thread::spawn(move || {
            while !start_emitting.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(5));
            }
            let mut connected = None;
            for index in 0..150 {
                if index == 28 {
                    prefix_tx.send(()).unwrap();
                    connected = Some(connected_rx.recv_timeout(Duration::from_secs(10)).unwrap());
                }
                if index == 140 {
                    let margin = super::super::single_writer::HANDOFF_MARGIN_MS as u64;
                    let remaining = Duration::from_millis(margin + 1)
                        .saturating_sub(connected.unwrap().elapsed());
                    thread::sleep(remaining);
                }
                let emitted_at = super::super::single_writer::now_ms();
                let (method, params, token) = if index % 5 == 0 {
                    (
                        "item/started",
                        json!({ "threadId": "thread-1", "turnId": "turn-1", "item": { "id": format!("item-{index}"), "type": "reasoning" } }),
                        format!("item-{index}"),
                    )
                } else {
                    let token = format!("d{index},");
                    (
                        "item/agentMessage/delta",
                        json!({ "threadId": "thread-1", "turnId": "turn-1", "itemId": "msg", "delta": token }),
                        token,
                    )
                };
                let message = json!({ "method": method, "params": params, "emittedAtMs": emitted_at });
                {
                    let mut subscribers = emitting.lock().unwrap();
                    for socket in subscribers.iter_mut() {
                        write_json(socket, message.clone());
                    }
                }
                emitted.lock().unwrap().push((method.to_string(), emitted_at, token));
                // Bursts let the workers coalesce deltas across the run.
                if index % 4 == 3 {
                    thread::sleep(Duration::from_millis(60));
                }
            }
        });

        let live = |_: &ProcessIdentity| true;
        let identity = |pid| ProcessIdentity { pid, started_at: None };
        let bus_journal = Arc::new(Mutex::new(Vec::new()));
        let management_journal = Arc::new(Mutex::new(Vec::new()));
        let bus_unowned = Arc::new(AtomicUsize::new(0));
        let management_unowned = Arc::new(AtomicUsize::new(0));
        let bus = AppServerRuntimeManager::new(Arc::new(RecordingSink {
            ledger: Arc::new(Ledger::new(&directory, identity(1), Role::Launcher, live)),
            journaled: bus_journal.clone(),
            unowned: bus_unowned.clone(),
        }));
        let management = AppServerRuntimeManager::new(Arc::new(RecordingSink {
            ledger: Arc::new(Ledger::new(&directory, identity(2), Role::Owner, live)),
            journaled: management_journal.clone(),
            unowned: management_unowned.clone(),
        }));
        let diagnostics = directory.join("native-events.jsonl");
        let connect = |manager: &AppServerRuntimeManager| {
            manager
                .connect_endpoint(
                    "cutex-1",
                    AppServerEndpoint::UnixSocket { socket_path: socket_path.clone() },
                    diagnostics.display().to_string(),
                    AppServerSchemaIdentity {
                        version: "test-schema".to_string(),
                        sha256: "test-schema-sha256".to_string(),
                    },
                    ThreadBootstrap::Resume(ThreadResumeParams {
                        thread_id: "thread-1".to_string(),
                        ..Default::default()
                    }),
                    1,
                    "host",
                    None,
                )
                .expect("connect runtime")
        };
        connect(&bus);
        started.store(true, Ordering::SeqCst);
        prefix_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        connect(&management);
        connected_tx.send(std::time::Instant::now()).unwrap();
        acceptor.join().expect("acceptor");
        emitter.join().expect("emitter");
        // Let both workers drain.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let expected = expected.lock().unwrap().clone();
        let tokens_of = |journal: &Arc<Mutex<Vec<Value>>>| {
            journal
                .lock()
                .unwrap()
                .iter()
                .flat_map(|raw| match raw["method"].as_str() {
                    Some("item/started") => vec![raw["params"]["item"]["id"].as_str().unwrap().to_string()],
                    _ => raw["params"]["delta"]
                        .as_str()
                        .unwrap()
                        .split_inclusive(',')
                        .map(str::to_string)
                        .collect(),
                })
                .collect::<Vec<_>>()
        };
        loop {
            let total = tokens_of(&bus_journal).len() + tokens_of(&management_journal).len();
            if total >= expected.len() || std::time::Instant::now() > deadline {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        thread::sleep(Duration::from_millis(100));
        let bus_tokens = tokens_of(&bus_journal);
        let management_tokens = tokens_of(&management_journal);
        let mut journaled = bus_tokens.iter().chain(&management_tokens).cloned().collect::<Vec<_>>();
        journaled.sort();
        let mut wanted = expected.iter().map(|(_, _, token)| token.clone()).collect::<Vec<_>>();
        wanted.sort();
        assert_eq!(journaled, wanted, "each native event exactly once");
        // Both sides wrote: the bus up to the cut, Management after it, and
        // Management saw (and skipped) the bus's part of its stream.
        assert!(!bus_tokens.is_empty() && !management_tokens.is_empty());
        assert!(management_unowned.load(Ordering::SeqCst) > 0);
        let cut = {
            let first_management = management_journal.lock().unwrap()[0]["emittedAtMs"].as_i64().unwrap();
            let last_bus = bus_journal.lock().unwrap().last().unwrap()["emittedAtMs"].as_i64().unwrap();
            assert!(last_bus < first_management, "the bus stops where Management starts");
            first_management
        };
        assert!(expected.iter().any(|(_, at, _)| *at >= cut));
        let started_records = fs::read_to_string(&diagnostics)
            .unwrap()
            .lines()
            .filter(|line| line.contains("item/started"))
            .count();
        assert_eq!(started_records, expected.iter().filter(|(method, _, _)| method == "item/started").count());

        assert!(management.disconnect("cutex-1").unwrap());
        assert!(bus.disconnect("cutex-1").unwrap());
        assert!(!directory.join("event-owners.json").exists(), "lease and registration released");
        subscribers.lock().unwrap().clear();
        let _ = fs::remove_dir_all(directory);
    }

    /// Deployed topology of a Claude runtime (r247 secondary, r23-live-check):
    /// the Agent Bus launched and observes the adapter, Management observes it
    /// too, one of them owns each event. The fake adapter filters like
    /// cute_claude `Engine.broadcast`: `claude/*` only to a peer that sent
    /// `claudeExtensions`, nothing it opted out of. A background subagent's
    /// `claude/task/updated` with `notifyParent` must reach exactly one sink;
    /// before the fix no observer asked for the extensions and none saw it.
    #[cfg(unix)]
    #[test]
    fn claude_observers_receive_the_task_notice_once_across_bus_and_management() {
        use super::super::single_writer::{Ledger, ProcessIdentity, Role};
        let directory = short_socket_test_directory();
        let socket_path = directory.join("adapter.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        type Peer = (WebSocket<std::os::unix::net::UnixStream>, bool, Vec<String>);
        let peers: Arc<Mutex<Vec<Peer>>> = Arc::new(Mutex::new(Vec::new()));
        let accepting = peers.clone();
        let acceptor = thread::spawn(move || {
            for _ in 0..2 {
                let (stream, _) = listener.accept().expect("accept client");
                let mut socket = tungstenite::accept(stream).expect("accept websocket");
                let initialize = read_json(&mut socket);
                assert_eq!(initialize["method"], "initialize");
                let capabilities = &initialize["params"]["capabilities"];
                let extensions = capabilities["claudeExtensions"] == json!(true);
                let opted_out = capabilities["optOutNotificationMethods"]
                    .as_array()
                    .expect("opt-out list")
                    .iter()
                    .map(|method| method.as_str().unwrap().to_string())
                    .collect::<Vec<_>>();
                assert_eq!(capabilities["claudeInteractiveApprovals"], json!(true));
                write_json(&mut socket, json!({ "id": initialize["id"].clone(), "result": { "userAgent": "cute-claude-app-server/test" } }));
                assert_eq!(read_json(&mut socket)["method"], "initialized");
                let resume = read_json(&mut socket);
                assert_eq!(resume["method"], "thread/resume");
                let mut peers = accepting.lock().unwrap();
                write_json(
                    &mut socket,
                    json!({ "id": resume["id"].clone(), "result": { "thread": { "id": "thread-1", "status": { "type": "idle" } } } }),
                );
                peers.push((socket, extensions, opted_out));
            }
        });
        let broadcast = |method: &str, params: Value| {
            let message = json!({ "method": method, "params": params, "emittedAtMs": super::super::single_writer::now_ms() });
            for (socket, extensions, opted_out) in peers.lock().unwrap().iter_mut() {
                if opted_out.iter().any(|opted| opted == method) || (method.starts_with("claude/") && !*extensions) {
                    continue;
                }
                write_json(socket, message.clone());
            }
        };
        let live = |_: &ProcessIdentity| true;
        let identity = |pid| ProcessIdentity { pid, started_at: None };
        let bus_journal = Arc::new(Mutex::new(Vec::new()));
        let management_journal = Arc::new(Mutex::new(Vec::new()));
        let bus = AppServerRuntimeManager::new(Arc::new(RecordingSink {
            ledger: Arc::new(Ledger::new(&directory, identity(1), Role::Launcher, live)),
            journaled: bus_journal.clone(),
            unowned: Arc::new(AtomicUsize::new(0)),
        }));
        let management = AppServerRuntimeManager::new(Arc::new(RecordingSink {
            ledger: Arc::new(Ledger::new(&directory, identity(2), Role::Owner, live)),
            journaled: management_journal.clone(),
            unowned: Arc::new(AtomicUsize::new(0)),
        }));
        let diagnostics = directory.join("management-events.jsonl");
        for manager in [&bus, &management] {
            manager
                .connect_endpoint(
                    "cutex-claude-1",
                    AppServerEndpoint::UnixSocket { socket_path: socket_path.clone() },
                    diagnostics.display().to_string(),
                    AppServerSchemaIdentity { version: "0.3.0+cutex".to_string(), sha256: "test".to_string() },
                    ThreadBootstrap::Resume(ThreadResumeParams { thread_id: "thread-1".to_string(), ..Default::default() }),
                    1,
                    "claude_subscription",
                    None,
                )
                .expect("connect Claude observer");
        }
        acceptor.join().expect("acceptor");
        broadcast("turn/started", json!({ "threadId": "thread-1", "turn": { "id": "turn-1", "items": [] } }));
        broadcast("claude/runtime/event", json!({ "threadId": "thread-1", "kind": "StreamEvent" }));
        broadcast("claude/task/updated", json!({ "threadId": "thread-1", "task": { "taskId": "bvvxedjjm", "ownedBySubagent": true, "status": "running", "taskType": "local_bash", "turnId": null } }));
        broadcast("turn/completed", json!({ "threadId": "thread-1", "turn": { "id": "turn-1", "items": [], "status": "completed" } }));
        broadcast("claude/task/updated", json!({ "threadId": "thread-1", "task": { "taskId": "afa1b240b52a47bb4", "status": "completed", "notifyParent": { "noticeId": "afa1b240b52a47bb4", "status": "completed", "summary": "bg-done" } } }));
        let methods = || {
            bus_journal.lock().unwrap().iter().chain(management_journal.lock().unwrap().iter())
                .map(|raw| (raw["method"].as_str().unwrap().to_string(), raw["params"]["task"]["notifyParent"].is_object()))
                .collect::<Vec<_>>()
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while methods().len() < 4 && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(20));
        }
        thread::sleep(Duration::from_millis(100));
        let seen = methods();
        assert_eq!(
            seen.iter().filter(|(method, notify)| method == "claude/task/updated" && *notify).count(),
            1,
            "the notifyParent frame reaches exactly one observer: {seen:?}"
        );
        assert_eq!(seen.len(), 4, "turn/started, the subagent command, turn/completed, the notice: {seen:?}");
        assert!(!seen.iter().any(|(method, _)| method == "claude/runtime/event"), "high-volume frames stay opted out");
        assert!(management.disconnect("cutex-claude-1").unwrap());
        assert!(bus.disconnect("cutex-claude-1").unwrap());
        peers.lock().unwrap().clear();
        let _ = fs::remove_dir_all(directory);
    }

    #[cfg(unix)]
    fn initialize_test_connection(socket: &mut WebSocket<std::os::unix::net::UnixStream>) {
        let initialize = read_json(socket);
        assert_eq!(initialize["method"], "initialize");
        write_json(
            socket,
            json!({ "id": initialize["id"].clone(), "result": { "userAgent": "test" } }),
        );
        assert_eq!(read_json(socket)["method"], "initialized");
    }

    #[cfg(unix)]
    fn read_json(socket: &mut WebSocket<std::os::unix::net::UnixStream>) -> Value {
        loop {
            match socket.read().expect("read websocket") {
                Message::Text(text) => {
                    let request: Value = serde_json::from_str(text.as_ref()).expect("parse websocket JSON");
                    let inventory = match request.get("method").and_then(Value::as_str) {
                        Some("claude/tasks/list") => Some(json!({"tasks":[],"completeInventory":false})),
                        Some("thread/backgroundTerminals/list" | "thread/loaded/list") => Some(json!({"data":[],"nextCursor":null})),
                        _ => None,
                    };
                    if let Some(result) = inventory {
                        write_json(socket, json!({"id":request["id"],"result":result}));
                        continue;
                    }
                    return request;
                }
                Message::Ping(payload) => socket
                    .send(Message::Pong(payload))
                    .expect("send websocket pong"),
                message => panic!("unexpected websocket message: {message:?}"),
            }
        }
    }

    #[cfg(unix)]
    fn write_json(socket: &mut WebSocket<std::os::unix::net::UnixStream>, value: Value) {
        socket
            .send(Message::Text(
                serde_json::to_string(&value)
                    .expect("serialize websocket JSON")
                    .into(),
            ))
            .expect("write websocket");
    }

    #[derive(Default)]
    struct EmptyRuntimeAgentBus {
        registrations: AtomicUsize,
    }

    impl RuntimeAgentBus for EmptyRuntimeAgentBus {
        fn register(&self, _request: &AgentBusRegisterRequest) -> anyhow::Result<()> {
            self.registrations.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn unregister(&self, _agent_id: &str) -> anyhow::Result<bool> {
            Ok(true)
        }

        fn poll(&self, _agent_id: &str) -> anyhow::Result<Vec<AgentBusMessage>> {
            Ok(Vec::new())
        }

        fn ack(&self, _agent_id: &str, message_ids: &[String]) -> anyhow::Result<usize> {
            Ok(message_ids.len())
        }
    }
}

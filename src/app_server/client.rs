use crate::platform::lock_accounting::checked_operation;
use std::collections::HashMap;
use std::fmt;
use std::io;
use std::io::Read;
use std::io::Write;
use std::net::IpAddr;
use std::net::SocketAddr;
use std::net::TcpStream;
use std::net::ToSocketAddrs;
#[cfg(unix)]
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::RecvTimeoutError;
use std::sync::mpsc::SyncSender;
use std::sync::mpsc::TryRecvError;
use std::sync::mpsc::TrySendError;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::thread;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

#[cfg(unix)]
use std::os::unix::net::UnixStream;

use serde_json::json;
use serde_json::Value;
use tungstenite::client::client_with_config;
use tungstenite::client::IntoClientRequest;
use tungstenite::http::header::AUTHORIZATION;
use tungstenite::http::HeaderValue;
use tungstenite::protocol::WebSocketConfig;
use tungstenite::Message;
use tungstenite::WebSocket;
use url::Host;
use url::Url;

use super::protocol::classify_inbound;
use super::protocol::error_response_message;
use super::protocol::notification_message;
use super::protocol::request_message;
use super::protocol::success_response_message;
use super::protocol::InboundMessage;
use super::protocol::RpcError;
use super::protocol::RpcNotification;
use super::protocol::RpcResponse;
use super::protocol::RpcResponseOutcome;
use super::protocol::RpcServerRequest;

#[cfg(test)]
thread_local! {
    /// Test probe: the next actor started from this thread counts its idle
    /// wakeups (a wait that ended with no command, no frame and no deadline).
    static TEST_IDLE_WAKES: std::cell::RefCell<Option<Arc<AtomicU64>>> = const { std::cell::RefCell::new(None) };
}

const ACTOR_POLL_INTERVAL: Duration = Duration::from_millis(50);
const ACTIVE_SOCKET_POLL_INTERVAL: Duration = Duration::from_millis(5);
const IDLE_SOCKET_PROBE_TIMEOUT: Duration = Duration::from_millis(1);
const CONNECT_RETRY_INTERVAL: Duration = Duration::from_millis(10);
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_COMMAND_CAPACITY: usize = 128;
const DEFAULT_EVENT_CAPACITY: usize = 512;
const EVENT_QUEUE_WIRE_BUDGET: usize = 8 * 1024 * 1024;
const MAX_COMMANDS_PER_TICK: usize = 64;
// Timed-out observed calls remain until a late reply or disconnect. Bound new
// admissions so an otherwise connected, nonreplying runtime cannot grow them
// forever; never discard an observer for a request already sent to native.
const MAX_PENDING_REQUESTS: usize = 128;

/// Measures event ownership and queued wire bytes. Independent atomics make a
/// concurrent snapshot approximate; after quiescence the lifecycle balances.
#[derive(Default)]
struct EventQueueMetrics {
    outstanding: AtomicU64,
    peak_outstanding: AtomicU64,
    reserved_wire_bytes: AtomicU64,
    peak_reserved_wire_bytes: AtomicU64,
    pending_sends: AtomicU64,
    received: AtomicU64,
    discarded: AtomicU64,
    sends_ok: AtomicU64,
    sends_failed: AtomicU64,
    blocking_calls: AtomicU64,
    blocking_total_ns: AtomicU64,
    blocking_max_ns: AtomicU64,
}

impl EventQueueMetrics {
    fn snapshot(&self) -> Value {
        json!({
            "schema": 1, "scope": "process", "approximate": true,
            "bytesMeasured": true,
            "queuedWireByteBudgetPerConnection": EVENT_QUEUE_WIRE_BUDGET,
            "reservedWireBytes": self.reserved_wire_bytes.load(Ordering::Relaxed),
            "peakReservedWireBytes": self.peak_reserved_wire_bytes.load(Ordering::Relaxed),
            "countDefinition": "outstanding_includes_send_attempts_buffered_events_and_receive_handoff_not_buffered_depth_pending_calls_may_overlap_received_events",
            "outstandingEvents": self.outstanding.load(Ordering::Relaxed),
            "peakOutstandingEvents": self.peak_outstanding.load(Ordering::Relaxed),
            "pendingSendCalls": self.pending_sends.load(Ordering::Relaxed),
            "receivedEvents": self.received.load(Ordering::Relaxed),
            "discardedEvents": self.discarded.load(Ordering::Relaxed),
            "successfulSends": self.sends_ok.load(Ordering::Relaxed),
            "failedSends": self.sends_failed.load(Ordering::Relaxed),
            "blockingSendCalls": self.blocking_calls.load(Ordering::Relaxed),
            "blockingSendTotalNs": self.blocking_total_ns.load(Ordering::Relaxed),
            "blockingSendMaxNs": self.blocking_max_ns.load(Ordering::Relaxed),
        })
    }
}

fn native_event_metrics() -> Arc<EventQueueMetrics> {
    static METRICS: std::sync::OnceLock<Arc<EventQueueMetrics>> = std::sync::OnceLock::new();
    METRICS.get_or_init(|| Arc::new(EventQueueMetrics::default())).clone()
}

/// Outstanding includes a send attempt's event, buffered events, and the tiny
/// receive handoff until extraction. Pending calls include send/try_send until
/// return, even if their event was already received. Do NOT subtract the two
/// to infer buffered depth. Discarded includes rejected sends and receiver-drop
/// cleanup. Blocking elapsed is the entire synchronous send call, not a claim
/// that every call waited on a full queue. Wire-byte reservations cover the
/// channel and the handoff into it, excluding a producer waiting for room.
pub(crate) fn event_queue_diagnostics() -> Value {
    native_event_metrics().snapshot()
}

struct QueuedEvent {
    event: Option<AppServerEvent>,
    metrics: Arc<EventQueueMetrics>,
    reservation: Option<WireReservation>,
}
impl QueuedEvent {
    fn new(event: AppServerEvent, metrics: &Arc<EventQueueMetrics>) -> Self {
        let outstanding = metrics.outstanding.fetch_add(1, Ordering::Relaxed) + 1;
        metrics.peak_outstanding.fetch_max(outstanding, Ordering::Relaxed);
        Self { event: Some(event), metrics: metrics.clone(), reservation: None }
    }
    fn receive(mut self) -> AppServerEvent {
        self.event.take().expect("queued event is extracted once")
    }
}
impl Drop for QueuedEvent {
    fn drop(&mut self) {
        if self.event.is_some() {
            self.metrics.discarded.fetch_add(1, Ordering::Relaxed);
        } else {
            self.metrics.received.fetch_add(1, Ordering::Relaxed);
        }
        self.metrics.outstanding.fetch_sub(1, Ordering::Relaxed);
    }
}

/// One transport actor and one receiver own this budget. A single message
/// larger than the budget can occupy an empty queue to preserve native
/// results and approvals. The WebSocket's existing message ceiling still
/// applies, and at most one additional message waits in this actor.
#[derive(Default)]
struct EventBudget {
    state: Mutex<BudgetState>,
    room: Condvar,
    defer_limit: AtomicBool,
}

#[derive(Default)]
struct BudgetState {
    wire_bytes: usize,
    closed: bool,
    #[cfg(test)]
    waiting_for_bytes: bool,
}

struct WireReservation {
    bytes: usize,
    budget: Arc<EventBudget>,
    metrics: Arc<EventQueueMetrics>,
}

impl Drop for WireReservation {
    fn drop(&mut self) {
        let mut state = self.budget.state.lock().unwrap_or_else(|err| err.into_inner());
        self.metrics.reserved_wire_bytes.fetch_sub(self.bytes as u64, Ordering::Relaxed);
        state.wire_bytes -= self.bytes;
        self.budget.room.notify_one();
    }
}

struct EventSender {
    sender: SyncSender<QueuedEvent>,
    metrics: Arc<EventQueueMetrics>,
    budget: Arc<EventBudget>,
    notification_filter: Option<&'static str>,
}

struct EventReceiver {
    receiver: Receiver<QueuedEvent>,
    budget: Arc<EventBudget>,
}

impl Drop for EventReceiver {
    fn drop(&mut self) {
        self.budget.state.lock().unwrap_or_else(|err| err.into_inner()).closed = true;
        self.budget.room.notify_one();
    }
}

struct PendingEventSend<'a>(&'a EventQueueMetrics);
impl Drop for PendingEventSend<'_> {
    fn drop(&mut self) {
        self.0.pending_sends.fetch_sub(1, Ordering::Relaxed);
    }
}

fn event_channel(capacity: usize, metrics: Arc<EventQueueMetrics>) -> (EventSender, EventReceiver) {
    let (sender, receiver) = mpsc::sync_channel(capacity);
    let budget = Arc::new(EventBudget::default());
    (EventSender { sender, metrics, budget: budget.clone(), notification_filter: None }, EventReceiver { receiver, budget })
}

impl EventSender {
    fn send(&self, event: AppServerEvent) -> Result<(), ()> {
        let bytes = local_event_size(&event);
        self.send_inner(event, bytes, false)
    }
    fn try_send(&self, event: AppServerEvent) -> Result<(), ()> {
        let bytes = local_event_size(&event);
        self.send_inner(event, bytes, true)
    }
    fn reserve(&self, bytes: usize, nonblocking: bool) -> Result<WireReservation, ()> {
        let mut state = self.budget.state.lock().unwrap_or_else(|err| err.into_inner());
        while !state.closed && !self.budget.defer_limit.load(Ordering::Relaxed) && state.wire_bytes != 0
            && state.wire_bytes.saturating_add(bytes) > EVENT_QUEUE_WIRE_BUDGET
        {
            if nonblocking { return Err(()); }
            #[cfg(test)]
            { state.waiting_for_bytes = true; }
            state = self.budget.room.wait(state).unwrap_or_else(|err| err.into_inner());
            #[cfg(test)]
            { state.waiting_for_bytes = false; }
        }
        if state.closed { return Err(()); }
        state.wire_bytes += bytes;
        let total = self.metrics.reserved_wire_bytes.fetch_add(bytes as u64, Ordering::Relaxed) + bytes as u64;
        self.metrics.peak_reserved_wire_bytes.fetch_max(total, Ordering::Relaxed);
        Ok(WireReservation { bytes, budget: self.budget.clone(), metrics: self.metrics.clone() })
    }
    fn enqueue(&self, mut event: QueuedEvent, bytes: usize, nonblocking: bool) -> Result<(), ()> {
        event.reservation = Some(self.reserve(bytes.max(1), nonblocking)?);
        if nonblocking {
            self.sender.try_send(event).map_err(|_| ())
        } else {
            self.sender.send(event).map_err(|_| ())
        }
    }
    fn send_inner(&self, event: AppServerEvent, bytes: usize, nonblocking: bool) -> Result<(), ()> {
        let event = QueuedEvent::new(event, &self.metrics);
        self.metrics.pending_sends.fetch_add(1, Ordering::Relaxed);
        let _pending = PendingEventSend(&self.metrics);
        let result = if nonblocking {
            self.enqueue(event, bytes, true)
        } else {
            let mut timing = crate::management::v2::control_timing::Trace::metrics_only(
                crate::management::v2::control_timing::Path::NativeEventSend);
            timing.stage(crate::management::v2::control_timing::Stage::QueueWait);
            self.metrics.blocking_calls.fetch_add(1, Ordering::Relaxed);
            let started = Instant::now();
            let result = self.enqueue(event, bytes, false);
            let elapsed = started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            self.metrics.blocking_total_ns.fetch_add(elapsed, Ordering::Relaxed);
            self.metrics.blocking_max_ns.fetch_max(elapsed, Ordering::Relaxed);
            timing.status(if result.is_ok() { 200 } else { 503 });
            result
        };
        if result.is_ok() {
            self.metrics.sends_ok.fetch_add(1, Ordering::Relaxed);
        } else {
            self.metrics.sends_failed.fetch_add(1, Ordering::Relaxed);
        }
        result
    }
}
impl EventReceiver {
    fn enable_byte_limit(&self) {
        if self.budget.defer_limit.load(Ordering::Relaxed) {
            let _state = self.budget.state.lock().unwrap_or_else(|err| err.into_inner());
            self.budget.defer_limit.store(false, Ordering::Relaxed);
        }
    }

    fn recv(&self) -> Result<AppServerEvent, mpsc::RecvError> {
        checked_operation!(ThreadWait, self.receiver.recv()).map(QueuedEvent::receive)
    }
    fn recv_timeout(&self, timeout: Duration) -> Result<AppServerEvent, RecvTimeoutError> {
        checked_operation!(ThreadWait, self.receiver.recv_timeout(timeout)).map(QueuedEvent::receive)
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum AppServerEndpoint {
    #[cfg(unix)]
    UnixSocket { socket_path: PathBuf },
    LoopbackWebSocket {
        url: String,
        bearer_token: Option<String>,
    },
}

impl std::fmt::Debug for AppServerEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            #[cfg(unix)]
            Self::UnixSocket { socket_path } => f.debug_struct("UnixSocket").field("socket_path", socket_path).finish(),
            Self::LoopbackWebSocket { url, bearer_token } => f.debug_struct("LoopbackWebSocket")
                .field("url", url).field("authenticated", &bearer_token.is_some()).finish(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct AppServerClientOptions {
    pub endpoint: AppServerEndpoint,
    pub client_name: String,
    pub client_title: String,
    pub client_version: String,
    pub experimental_api: bool,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    /// Absolute startup deadline for connect and initialize only.
    pub startup_deadline: Option<Instant>,
    pub command_capacity: usize,
    pub event_capacity: usize,
    /// Additional `initialize` capabilities (e.g. `claudeInteractiveApprovals`
    /// for the Claude adapter). The two standard keys always win.
    pub extra_capabilities: serde_json::Map<String, Value>,
    /// `optOutNotificationMethods`: notifications the server should not send
    /// this connection (the Claude observer's high-volume `claude/*` frames).
    pub opt_out_notification_methods: Vec<String>,
}

impl AppServerClientOptions {
    pub fn new(endpoint: AppServerEndpoint) -> Self {
        Self {
            endpoint,
            client_name: "cutex".to_string(),
            client_title: "cutex".to_string(),
            client_version: env!("CARGO_PKG_VERSION").to_string(),
            experimental_api: true,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            startup_deadline: None,
            command_capacity: DEFAULT_COMMAND_CAPACITY,
            event_capacity: DEFAULT_EVENT_CAPACITY,
            extra_capabilities: serde_json::Map::new(),
            opt_out_notification_methods: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum AppServerClientError {
    InvalidEndpoint(String),
    InvalidOptions(String),
    Connect(String),
    Transport(String),
    Protocol(String),
    Rpc(RpcError),
    Timeout { method: String },
    Disconnected(String),
    RequestIdInUse(String),
    Backpressure(&'static str),
    Shutdown,
}

impl fmt::Display for AppServerClientError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEndpoint(message)
            | Self::InvalidOptions(message)
            | Self::Connect(message)
            | Self::Transport(message)
            | Self::Protocol(message)
            | Self::Disconnected(message)
            | Self::RequestIdInUse(message) => formatter.write_str(message),
            Self::Rpc(error) => write!(
                formatter,
                "app-server request failed with {}: {}",
                error.code, error.message
            ),
            Self::Timeout { method } => {
                write!(formatter, "timed out waiting for app-server {method}")
            }
            Self::Backpressure(queue) => write!(formatter, "app-server {queue} queue is full"),
            Self::Shutdown => formatter.write_str("app-server client is shut down"),
        }
    }
}

impl std::error::Error for AppServerClientError {}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum RpcRequestIdKey {
    String(String),
    Integer(i64),
}

impl RpcRequestIdKey {
    fn from_value(id: &Value) -> Result<Self, AppServerClientError> {
        if let Some(id) = id.as_str() {
            return Ok(Self::String(id.to_string()));
        }
        if let Some(id) = id.as_i64() {
            return Ok(Self::Integer(id));
        }
        Err(AppServerClientError::Protocol(
            "app-server request id must be a string or signed 64-bit integer".to_string(),
        ))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum AppServerEvent {
    Notification(RpcNotification),
    ServerRequest(RpcServerRequest),
    ProtocolViolation { message: String },
    Disconnected { reason: String },
}

fn local_event_size(event: &AppServerEvent) -> usize {
    match event {
        AppServerEvent::ProtocolViolation { message } => message.len(),
        AppServerEvent::Disconnected { reason } => reason.len(),
        AppServerEvent::Notification(notification) =>
            crate::management::v2::event_blobs::encoded_len(&notification.raw),
        AppServerEvent::ServerRequest(request) =>
            crate::management::v2::event_blobs::encoded_len(&request.raw),
    }
}

thread_local! {
    static RPC_DEADLINE: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
}

/// Limit all synchronous RPCs on this thread to a single operation deadline.
/// Nested scopes can shorten but cannot extend the enclosing deadline.
pub fn with_rpc_deadline<T>(deadline: Instant, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<Instant>);
    impl Drop for Restore {
        fn drop(&mut self) {
            RPC_DEADLINE.with(|value| value.set(self.0));
        }
    }
    let previous = RPC_DEADLINE.with(|value| {
        let previous = value.get();
        value.set(Some(previous.map_or(deadline, |old| old.min(deadline))));
        previous
    });
    let _restore = Restore(previous);
    run()
}

/// Commands for one connection actor. On Unix each queued command also
/// writes a byte to the actor's wake pipe, so an idle actor sleeps in
/// `poll(2)` on the socket and that pipe instead of polling a timeout.
#[derive(Clone)]
struct CommandSender {
    tx: SyncSender<ActorCommand>,
    #[cfg(unix)]
    wake: Option<Arc<ActorWake>>,
}

impl From<SyncSender<ActorCommand>> for CommandSender {
    fn from(tx: SyncSender<ActorCommand>) -> Self {
        Self { tx, #[cfg(unix)] wake: None }
    }
}

impl CommandSender {
    fn send(&self, command: ActorCommand) -> Result<(), mpsc::SendError<ActorCommand>> {
        let sent = self.tx.send(command);
        if sent.is_ok() {
            self.notify();
        }
        sent
    }

    fn try_send(&self, command: ActorCommand) -> Result<(), TrySendError<ActorCommand>> {
        let sent = self.tx.try_send(command);
        if sent.is_ok() {
            self.notify();
        }
        sent
    }

    fn notify(&self) {
        #[cfg(unix)]
        if let Some(wake) = &self.wake {
            wake.notify();
        }
    }
}

/// The writing end of an actor's wake pipe. Dropping the last sender closes
/// it, which wakes the actor to observe that every handle is gone.
#[cfg(unix)]
struct ActorWake(UnixStream);

#[cfg(unix)]
impl ActorWake {
    fn pair() -> io::Result<(Arc<Self>, UnixStream)> {
        let (writer, reader) = UnixStream::pair()?;
        writer.set_nonblocking(true)?;
        reader.set_nonblocking(true)?;
        Ok((Arc::new(Self(writer)), reader))
    }

    fn notify(&self) {
        // A full pipe already holds a pending wake; nothing is lost.
        let _ = (&self.0).write(&[1]);
    }
}

/// The actor's end of [`CommandSender`].
struct ActorCommands {
    rx: Receiver<ActorCommand>,
    #[cfg(unix)]
    wake: Option<UnixStream>,
}

impl From<Receiver<ActorCommand>> for ActorCommands {
    fn from(rx: Receiver<ActorCommand>) -> Self {
        Self { rx, #[cfg(unix)] wake: None }
    }
}

#[derive(Clone)]
pub struct AppServerHandle {
    request_hook: Arc<RequestHooks>,
    initialize_response: Arc<std::sync::OnceLock<Value>>,
    command_tx: CommandSender,
    next_id: Arc<AtomicU64>,
    history_activity: Arc<AtomicU64>,
    default_timeout: Duration,
    startup_deadline: Option<Instant>,
    disconnect_reason: Arc<Mutex<Option<String>>>,
}

#[derive(Clone)]
pub struct AppServerConnectionIdentity(std::sync::Weak<AtomicU64>);

impl PartialEq for AppServerConnectionIdentity {
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}

struct ResponseObserver {
    callback: Box<dyn FnOnce(&RpcResponse) + Send>,
    retain_after_timeout: Option<Duration>,
}

/// Optional controller middleware, shared by clones of a bound connection.
/// Runs on the requesting thread, never on the transport actor. Implementors
/// must ignore their own auxiliary RPCs to avoid recursive request handling.
pub trait RequestHook: Send + Sync {
    fn before(&self, handle: &AppServerHandle, message: &Value);
    fn after(&self, handle: &AppServerHandle, method: &str, response: &Result<RpcResponse, AppServerClientError>);
    fn observe(&self, _handle: &AppServerHandle, _event: &AppServerEvent) {}
}

#[derive(Default)]
struct RequestHooks {
    identity: std::sync::OnceLock<Arc<dyn RequestHook>>,
    memory: std::sync::OnceLock<Arc<dyn RequestHook>>,
    agendas: std::sync::OnceLock<Arc<dyn RequestHook>>,
    owner_variables: std::sync::OnceLock<Arc<dyn RequestHook>>,
}
impl RequestHooks {
    fn iter(&self)->impl Iterator<Item=&Arc<dyn RequestHook>> {
        self.memory.get().into_iter().chain(self.agendas.get()).chain(self.identity.get()).chain(self.owner_variables.get())
    }
}

impl AppServerHandle {
    /// Scope a clone to startup work without changing the published runtime
    /// handle or the timeouts of ordinary requests.
    pub fn with_startup_deadline(mut self, deadline: Option<Instant>) -> Self {
        self.startup_deadline = deadline;
        self
    }

    pub fn install_request_hook(&self, hook: Arc<dyn RequestHook>) {
        let _ = self.request_hook.memory.set(hook);
    }
    pub(crate) fn install_agenda_hook(&self,hook:Arc<dyn RequestHook>){
        let _=self.request_hook.agendas.set(hook);
    }
    pub(crate) fn install_identity_hook(&self, hook: Arc<dyn RequestHook>) {
        let _ = self.request_hook.identity.set(hook);
    }
    pub(crate) fn install_owner_variables_hook(&self, hook: Arc<dyn RequestHook>) {
        let _ = self.request_hook.owner_variables.set(hook);
    }
    /// Called by the owning event consumer, not by the socket actor.
    pub fn observe_request_hook(&self, event: &AppServerEvent) {
        for hook in self.request_hook.iter(){hook.observe(self,event);}
    }
    /// Install a cheap, memory-only lifecycle observer on the transport actor.
    /// Receives item/started, item/completed, thread/started, claude/task/updated
    /// and disconnect, in wire order with response observers before the durable
    /// consumer queue. Text/output fragments do not invoke this observer.
    /// The callback must never issue requests or wait on the event consumer.
    pub fn observe_notifications(&self, observer: Box<dyn Fn(&AppServerEvent) + Send>) -> Result<(), AppServerClientError> {
        self.command_tx.send(ActorCommand::ObserveNotifications(observer))
            .map_err(|_| AppServerClientError::Shutdown)
    }
    /// Capabilities of this exact connection, cached by its original initialize.
    /// Reading them never initializes again or performs transport IO.
    pub fn initialize_response(&self) -> Option<&Value> {
        self.initialize_response.get()
    }
    /// Transport health is independent of draining the lossless event queue.
    /// A disconnected event may be delayed (or the bounded queue may be full).
    pub fn disconnect_reason(&self) -> Option<String> {
        self.disconnect_reason.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Clones of one actor share this identity; a reconnect in the same runtime
    /// generation is still a different connection.
    pub fn same_connection(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.next_id, &other.next_id)
    }

    pub fn connection_identity(&self) -> AppServerConnectionIdentity {
        AppServerConnectionIdentity(Arc::downgrade(&self.next_id))
    }

    /// Snapshot of Native writes and notifications on this connection.
    pub fn history_activity(&self) -> u64 {
        self.history_activity.load(Ordering::Acquire)
    }

    pub fn request_timeout(&self) -> Duration {
        self.default_timeout
    }

    /// Observe the exact response before later notifications are delivered.
    /// The observer survives a caller timeout (until response/disconnect), for
    /// ephemeral resources that must be cleaned up even after an unknown result.
    /// It must not block on native I/O; schedule follow-up work off the actor.
    pub fn request_observed_with_timeout(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
        observer: Box<dyn FnOnce(&RpcResponse) + Send>,
    ) -> Result<Value, AppServerClientError> {
        let id = format!("cutex-observed-{}", uuid::Uuid::new_v4());
        let response = self.request_rpc_message_observed(
            request_message(json!(id), method, params),
            timeout,
            Some(observer),
        )?;
        match response.outcome {
            RpcResponseOutcome::Result(result) => Ok(result),
            RpcResponseOutcome::Error(error) => Err(AppServerClientError::Rpc(error)),
        }
    }
    pub fn request(&self, method: &str, params: Value) -> Result<Value, AppServerClientError> {
        self.request_with_timeout(method, params, self.default_timeout)
    }

    pub fn request_with_timeout(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, AppServerClientError> {
        let id = self
            .next_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| {
                (id <= i64::MAX as u64).then(|| id + 1)
            })
            .map_err(|_| {
                AppServerClientError::InvalidOptions(
                    "app-server request id space is exhausted".to_string(),
                )
            })?;
        let response = self.request_rpc_with_timeout(Value::from(id), method, params, timeout)?;
        match response.outcome {
            RpcResponseOutcome::Result(result) => Ok(result),
            RpcResponseOutcome::Error(error) => Err(AppServerClientError::Rpc(error)),
        }
    }

    pub fn request_raw(
        &self,
        id: Value,
        method: &str,
        params: Value,
    ) -> Result<Value, AppServerClientError> {
        self.request_raw_with_timeout(id, method, params, self.default_timeout)
    }

    pub fn request_raw_with_timeout(
        &self,
        id: Value,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, AppServerClientError> {
        self.request_rpc_message_with_timeout(request_message(id, method, params), timeout)
            .map(|response| response.raw)
    }

    pub fn request_raw_message(&self, message: Value) -> Result<Value, AppServerClientError> {
        self.request_raw_message_with_timeout(message, self.default_timeout)
    }

    /// Keep an observer after the caller deadline for at most the given grace
    /// period. Captured resources are dropped on expiry, refusal or disconnect.
    pub fn request_raw_message_with_late_observer(
        &self,
        message: Value,
        grace: Duration,
        observer: Box<dyn FnOnce(&RpcResponse) + Send>,
    ) -> Result<Value, AppServerClientError> {
        self.request_rpc_with_observer(message, self.default_timeout, Some(ResponseObserver {
            callback: observer,
            retain_after_timeout: Some(grace),
        })).map(|response| response.raw)
    }

    pub fn request_raw_message_with_timeout(
        &self,
        message: Value,
        timeout: Duration,
    ) -> Result<Value, AppServerClientError> {
        self.request_rpc_message_with_timeout(message, timeout)
            .map(|response| response.raw)
    }

    /// Internal settlement probes have an absolute deadline shared with lane
    /// admission. Do not add the normal caller-side polling allowance or run
    /// request middleware that may consume a separate timeout.
    pub fn request_raw_message_until(
        &self,
        message: Value,
        deadline: Instant,
    ) -> Result<Value, AppServerClientError> {
        self.request_rpc_message_at(message, deadline, deadline, None)
            .map(|response| response.raw)
    }

    fn request_rpc_with_timeout(
        &self,
        id: Value,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<RpcResponse, AppServerClientError> {
        self.request_rpc_message_with_timeout(request_message(id, method, params), timeout)
    }

    fn request_rpc_message_with_timeout(
        &self,
        message: Value,
        timeout: Duration,
    ) -> Result<RpcResponse, AppServerClientError> {
        self.request_rpc_message_observed(message, timeout, None)
    }

    fn request_rpc_message_observed(
        &self,
        message: Value,
        timeout: Duration,
        response_observer: Option<Box<dyn FnOnce(&RpcResponse) + Send>>,
    ) -> Result<RpcResponse, AppServerClientError> {
        self.request_rpc_with_observer(message, timeout, response_observer.map(|callback| ResponseObserver {
            callback,
            retain_after_timeout: None,
        }))
    }

    fn request_rpc_with_observer(
        &self,
        message: Value,
        timeout: Duration,
        response_observer: Option<ResponseObserver>,
    ) -> Result<RpcResponse, AppServerClientError> {
        let method = message.get("method").and_then(Value::as_str).unwrap_or("").to_string();
        for hook in self.request_hook.iter(){hook.before(self,&message);}
        let result = self.request_rpc_message_unhooked(message, timeout, response_observer);
        for hook in self.request_hook.iter(){hook.after(self,&method,&result);}
        result
    }

    fn request_rpc_message_unhooked(
        &self,
        message: Value,
        timeout: Duration,
        response_observer: Option<ResponseObserver>,
    ) -> Result<RpcResponse, AppServerClientError> {
        let timeout = match self.startup_deadline {
            Some(deadline) => timeout.min(super::startup::remaining(
                deadline, message.get("method").and_then(Value::as_str).unwrap_or("native request"),
            )?),
            None => timeout,
        };
        if timeout.is_zero() {
            return Err(AppServerClientError::InvalidOptions(
                "app-server request timeout must be positive".to_string(),
            ));
        }
        let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
            AppServerClientError::InvalidOptions(
                "app-server request timeout exceeds the supported range".to_string(),
            )
        })?;
        let wait_until = deadline.checked_add(ACTOR_POLL_INTERVAL * 2).unwrap_or(deadline);
        self.request_rpc_message_at(message, deadline, wait_until, response_observer)
    }

    fn request_rpc_message_at(
        &self,
        message: Value,
        deadline: Instant,
        wait_until: Instant,
        response_observer: Option<ResponseObserver>,
    ) -> Result<RpcResponse, AppServerClientError> {
        let (deadline, wait_until) = RPC_DEADLINE.with(|scope| {
            scope.get().map_or((deadline, wait_until), |limit| {
                (deadline.min(limit), wait_until.min(limit))
            })
        });
        let (id, method) = request_identity(&message)?;
        if method.is_empty() {
            return Err(AppServerClientError::Protocol(
                "app-server request method must not be empty".to_string(),
            ));
        }
        RpcRequestIdKey::from_value(&id)?;
        if Instant::now() >= deadline {
            return Err(AppServerClientError::Timeout { method });
        }
        let (response_tx, response_rx) = mpsc::sync_channel(1);
        self.send_command(ActorCommand::Request {
            id,
            method: method.clone(),
            message,
            deadline,
            response_tx,
            response_observer,
        })?;
        checked_operation!(ThreadWait, response_rx
            .recv_timeout(wait_until.saturating_duration_since(Instant::now())))
            .map_err(|error| match error {
                RecvTimeoutError::Timeout => AppServerClientError::Timeout {
                    method: method.clone(),
                },
                RecvTimeoutError::Disconnected => AppServerClientError::Disconnected(
                    "app-server actor stopped before returning a response".to_string(),
                ),
            })?
    }

    pub fn notify(&self, method: &str, params: Option<Value>) -> Result<(), AppServerClientError> {
        if method.is_empty() {
            return Err(AppServerClientError::Protocol(
                "app-server notification method must not be empty".to_string(),
            ));
        }
        self.send_command(ActorCommand::Send(notification_message(method, params)))
    }

    pub fn respond_result(&self, id: Value, result: Value) -> Result<(), AppServerClientError> {
        self.send_command(ActorCommand::Send(success_response_message(id, result)))
    }

    pub fn respond_error(
        &self,
        id: Value,
        code: i64,
        message: &str,
        data: Option<Value>,
    ) -> Result<(), AppServerClientError> {
        self.send_command(ActorCommand::Send(error_response_message(
            id, code, message, data,
        )))
    }

    pub fn respond_raw(&self, message: Value) -> Result<(), AppServerClientError> {
        match classify_inbound(message.clone()) {
            Ok(InboundMessage::Response(_)) => {}
            Ok(_) => {
                return Err(AppServerClientError::Protocol(
                    "app-server server-request response must be a JSON-RPC response".to_string(),
                ));
            }
            Err(error) => return Err(AppServerClientError::Protocol(error.to_string())),
        }
        let (response_tx, response_rx) = mpsc::sync_channel(1);
        self.send_command(ActorCommand::Write {
            message,
            response_tx,
        })?;
        checked_operation!(ThreadWait, response_rx
            .recv_timeout(self.default_timeout + ACTOR_POLL_INTERVAL + ACTOR_POLL_INTERVAL))
            .map_err(|error| match error {
                RecvTimeoutError::Timeout => AppServerClientError::Timeout {
                    method: "native server-request response write".to_string(),
                },
                RecvTimeoutError::Disconnected => AppServerClientError::Disconnected(
                    "app-server actor stopped before confirming the response write".to_string(),
                ),
            })?
    }

    pub fn shutdown(&self) -> Result<(), AppServerClientError> {
        self.command_tx
            .send(ActorCommand::Shutdown)
            .map_err(|_| AppServerClientError::Shutdown)
    }

    fn send_command(&self, command: ActorCommand) -> Result<(), AppServerClientError> {
        self.command_tx
            .try_send(command)
            .map_err(|error| match error {
                TrySendError::Full(_) => AppServerClientError::Backpressure("command"),
                TrySendError::Disconnected(_) => AppServerClientError::Shutdown,
            })
    }
}

fn request_identity(message: &Value) -> Result<(Value, String), AppServerClientError> {
    let object = message.as_object().ok_or_else(|| {
        AppServerClientError::Protocol("app-server request must be a JSON object".to_string())
    })?;
    let id = object
        .get("id")
        .filter(|id| !id.is_null())
        .cloned()
        .ok_or_else(|| {
            AppServerClientError::Protocol("app-server request omitted id".to_string())
        })?;
    RpcRequestIdKey::from_value(&id)?;
    let method = object
        .get("method")
        .and_then(Value::as_str)
        .filter(|method| !method.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            AppServerClientError::Protocol(
                "app-server request method must be a non-empty string".to_string(),
            )
        })?;
    Ok((id, method))
}

pub struct AppServerClient {
    handle: AppServerHandle,
    event_rx: Option<EventReceiver>,
    control_drain: Option<ControlEventDrain>,
    actor: Option<JoinHandle<()>>,
    initialize_response: Value,
}

/// A control-only connection has no event owner. Consume its duplicate events
/// independently of RPC calls, including while the caller keeps it idle.
/// Runtime owners must retain the normal lossless receiver instead.
struct ControlEventDrain {
    stop: SyncSender<()>,
    worker: JoinHandle<()>,
}

impl ControlEventDrain {
    /// Ask the worker to stop at its next event. It keeps consuming until
    /// then, so an actor blocked on an event send still reaches a shutdown
    /// command; the actor's exit (its sender dropped) ends an idle worker.
    fn request_stop(&self) {
        let _ = self.stop.try_send(());
    }

    fn join(self) {
        let _ = checked_operation!(ThreadWait, self.worker.join());
    }
}

impl AppServerClient {
    pub fn connect(options: AppServerClientOptions) -> Result<Self, AppServerClientError> {
        Self::connect_with_event_policy(options, false, None)
    }

    /// Secondary RPC connection only: start consuming before JSON-RPC initialize.
    /// The WebSocket transport handshake still precedes actor creation.
    pub(crate) fn connect_rpc_only(options: AppServerClientOptions) -> Result<Self, AppServerClientError> {
        Self::connect_with_event_policy(options, true, None)
    }

    /// Keep the one notification the external-input bridge polls. The owner
    /// connection handles other native events and server requests.
    pub(crate) fn connect_with_hints(
        options: AppServerClientOptions,
        method: &'static str,
    ) -> Result<Self, AppServerClientError> {
        Self::connect_with_event_policy(options, false, Some(method))
    }

    fn connect_with_event_policy(
        options: AppServerClientOptions,
        control: bool,
        notification_filter: Option<&'static str>,
    ) -> Result<Self, AppServerClientError> {
        if options.command_capacity == 0 || options.event_capacity == 0 {
            return Err(AppServerClientError::InvalidOptions(
                "app-server channel capacities must be positive".to_string(),
            ));
        }
        if options.connect_timeout.is_zero() || options.request_timeout.is_zero() {
            return Err(AppServerClientError::InvalidOptions(
                "app-server connect and request timeouts must be positive".to_string(),
            ));
        }
        let connect_timeout = match options.startup_deadline {
            Some(deadline) => super::startup::remaining(deadline, "native connect")?,
            None => options.connect_timeout,
        };
        let socket = connect_websocket(&options.endpoint, connect_timeout)?;
        let (command_tx, command_rx) = mpsc::sync_channel(options.command_capacity);
        #[cfg(unix)]
        let (wake, wake_rx) = ActorWake::pair()
            .map_err(|error| AppServerClientError::Connect(format!("actor wake: {error}")))?;
        #[cfg(unix)]
        let command_tx = CommandSender { tx: command_tx, wake: Some(wake) };
        #[cfg(unix)]
        let command_rx = ActorCommands { rx: command_rx, wake: Some(wake_rx) };
        #[cfg(not(unix))]
        let (command_tx, command_rx) = (CommandSender::from(command_tx), ActorCommands::from(command_rx));
        let (mut event_tx, event_rx) = event_channel(options.event_capacity, native_event_metrics());
        // Owner bootstrap (initialize, resume and active-turn recovery) may
        // require RPC replies before its event loop can consume native events.
        // Keep the existing count cap through startup and enable the byte
        // limit at the first read. RPC-only drains and narrow hint
        // subscriptions can enforce the byte limit from initialize onward.
        event_tx.budget.defer_limit.store(!control && notification_filter.is_none(), Ordering::Relaxed);
        event_tx.notification_filter = notification_filter;
        let disconnect_reason = Arc::new(Mutex::new(None));
        let actor_disconnect_reason = disconnect_reason.clone();
        let history_activity = Arc::<AtomicU64>::default();
        let actor_activity = history_activity.clone();
        #[cfg(test)]
        let idle_wakes = TEST_IDLE_WAKES.with(|probe| probe.borrow_mut().take());
        #[cfg(not(test))]
        let idle_wakes = None;
        let actor = thread::spawn(move || run_actor(socket, command_rx, event_tx, actor_disconnect_reason, actor_activity, MAX_PENDING_REQUESTS, idle_wakes));
        let handle = AppServerHandle {
            initialize_response: Default::default(),
            request_hook: Default::default(),
            command_tx,
            next_id: Arc::new(AtomicU64::new(1)),
            history_activity,
            default_timeout: options.request_timeout,
            startup_deadline: None,
            disconnect_reason,
        };
        // Own both threads before any fallible initialization. Error cleanup uses
        // the same receiver-before-actor Drop ordering as an established client.
        let mut client = Self {
            handle,
            event_rx: Some(event_rx),
            control_drain: None,
            actor: Some(actor),
            initialize_response: Value::Null,
        };
        if control {
            client.drain_control_events()?;
        }
        let mut capabilities = options.extra_capabilities.clone();
        capabilities.insert(
            "experimentalApi".to_string(),
            Value::Bool(options.experimental_api),
        );
        capabilities.insert(
            "optOutNotificationMethods".to_string(),
            json!(options.opt_out_notification_methods),
        );
        client.initialize_response = client.handle.clone().with_startup_deadline(options.startup_deadline).request(
            "initialize",
            json!({
                "clientInfo": {
                    "name": options.client_name,
                    "title": options.client_title,
                    "version": options.client_version,
                },
                "capabilities": capabilities,
            }),
        )?;
        let _ = client.handle.initialize_response.set(client.initialize_response.clone());
        if let Some(deadline) = options.startup_deadline {
            super::startup::remaining(deadline, "native initialized")?;
        }
        client.handle.notify("initialized", None)?;
        Ok(client)
    }

    pub fn handle(&self) -> AppServerHandle {
        self.handle.clone()
    }

    pub fn initialize_response(&self) -> &Value {
        &self.initialize_response
    }

    /// Only for a secondary RPC connection whose owner handles events and
    /// approvals on another connection. This never answers server requests or
    /// persists duplicate notifications. Event observation is unavailable after
    /// this transfer; callers needing hints must keep the normal receiver.
    pub(crate) fn drain_control_events(&mut self) -> Result<(), AppServerClientError> {
        let receiver = self.event_rx.take().ok_or_else(|| {
            AppServerClientError::InvalidOptions("app-server event receiver already transferred".into())
        })?;
        receiver.enable_byte_limit();
        let (stop, stopped) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("cutex-control-events".into())
            // Blocks on the next event: no timer. It ends with the actor
            // (its Disconnected event or the dropped sender), or after a stop
            // request at the next event (a producer that never stops).
            .spawn(move || loop {
                match checked_operation!(ThreadWait, receiver.recv()) {
                    Ok(AppServerEvent::Disconnected { .. }) | Err(_) => break,
                    Ok(_) => {}
                }
                match stopped.try_recv() {
                    Ok(()) | Err(TryRecvError::Disconnected) => break,
                    Err(TryRecvError::Empty) => {}
                }
            })
            .map_err(|error| AppServerClientError::Connect(format!("control event worker: {error}")))?;
        self.control_drain = Some(ControlEventDrain { stop, worker });
        Ok(())
    }

    fn event_receiver(&self) -> Result<&EventReceiver, AppServerClientError> {
        let receiver = self.event_rx.as_ref().ok_or_else(|| {
            AppServerClientError::Disconnected("app-server event stream closed".to_string())
        })?;
        receiver.enable_byte_limit();
        Ok(receiver)
    }

    pub fn recv_event(&self) -> Result<AppServerEvent, AppServerClientError> {
        checked_operation!(ThreadWait, self.event_receiver()?.recv()).map_err(|_| {
            AppServerClientError::Disconnected("app-server event stream closed".to_string())
        })
    }

    pub fn recv_event_timeout(
        &self,
        timeout: Duration,
    ) -> Result<Option<AppServerEvent>, AppServerClientError> {
        match checked_operation!(ThreadWait, self.event_receiver()?.recv_timeout(timeout)) {
            Ok(event) => Ok(Some(event)),
            Err(RecvTimeoutError::Timeout) => Ok(None),
            Err(RecvTimeoutError::Disconnected) => Err(AppServerClientError::Disconnected(
                "app-server event stream closed".to_string(),
            )),
        }
    }
}

impl Drop for AppServerClient {
    fn drop(&mut self) {
        #[cfg(feature = "stock-launch-test-hook")]
        super::private_restart_phase("client.drop.begin");
        // The actor may be blocked applying lossless event backpressure. Drop
        // its receiver before joining so shutdown can always unblock the send.
        drop(self.event_rx.take());
        let drain = self.control_drain.take();
        if let Some(drain) = &drain {
            drain.request_stop();
        }
        let _ = self.handle.shutdown();
        if let Some(drain) = drain {
            drain.join();
        }
        #[cfg(feature = "stock-launch-test-hook")]
        super::private_restart_phase("client.drop.actor_join.begin");
        if let Some(actor) = self.actor.take() {
            let _ = checked_operation!(ThreadWait, actor.join());
        }
        #[cfg(feature = "stock-launch-test-hook")]
        super::private_restart_phase("client.drop.end");
    }
}

#[cfg(test)]
pub(crate) fn saturated_event_client_for_test() -> (AppServerClient, Receiver<()>) {
    let (command_tx, command_rx) = mpsc::sync_channel(1);
    let handle = AppServerHandle {
        command_tx: command_tx.into(),
        next_id: Arc::new(AtomicU64::new(1)),
        history_activity: Default::default(),
        default_timeout: Duration::from_secs(1),
        startup_deadline: None,
        disconnect_reason: Arc::new(Mutex::new(None)),
        initialize_response: Default::default(),
        request_hook: Default::default(),
    };
    let (event_tx, event_rx) = event_channel(1, Arc::new(EventQueueMetrics::default()));
    event_tx
        .send(AppServerEvent::ProtocolViolation {
            message: "queued event".to_string(),
        })
        .expect("fill event queue");
    let (send_attempted_tx, send_attempted_rx) = mpsc::sync_channel(1);
    let actor = thread::spawn(move || {
        let _command_rx = command_rx;
        send_attempted_tx
            .send(())
            .expect("signal saturated send attempt");
        assert!(!emit_event(
            &event_tx,
            AppServerEvent::ProtocolViolation {
                message: "blocked event".to_string(),
            },
        ));
    });
    (
        AppServerClient {
            handle,
            event_rx: Some(event_rx),
            control_drain: None,
            actor: Some(actor),
            initialize_response: json!({}),
        },
        send_attempted_rx,
    )
}

enum ActorCommand {
    ObserveNotifications(Box<dyn Fn(&AppServerEvent) + Send>),
    Request {
        id: Value,
        method: String,
        message: Value,
        deadline: Instant,
        response_tx: SyncSender<Result<RpcResponse, AppServerClientError>>,
        response_observer: Option<ResponseObserver>,
    },
    Send(Value),
    Write {
        message: Value,
        response_tx: SyncSender<Result<(), AppServerClientError>>,
    },
    Shutdown,
}

struct PendingRequest {
    method: String,
    deadline: Instant,
    response_tx: SyncSender<Result<RpcResponse, AppServerClientError>>,
    response_observer: Option<ResponseObserver>,
    timed_out: bool,
}

enum ConnectionStream {
    #[cfg(unix)]
    Unix(UnixStream),
    Tcp {
        stream: TcpStream,
        #[cfg(windows)]
        read_timeout: std::cell::Cell<Option<Duration>>,
        #[cfg(windows)]
        handshake_deadline: std::cell::Cell<Option<Instant>>,
    },
}

impl ConnectionStream {
    fn tcp(stream: TcpStream) -> Self {
        Self::Tcp {
            stream,
            #[cfg(windows)]
            read_timeout: std::cell::Cell::new(None),
            #[cfg(windows)]
            handshake_deadline: std::cell::Cell::new(None),
        }
    }

    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match self {
            #[cfg(unix)]
            Self::Unix(stream) => stream.set_read_timeout(timeout),
            #[cfg(not(windows))]
            Self::Tcp { stream } => stream.set_read_timeout(timeout),
            #[cfg(windows)]
            Self::Tcp { stream, read_timeout, .. } => {
                if let Some(timeout) = timeout {
                    if timeout.is_zero() {
                        return Err(io::Error::new(io::ErrorKind::InvalidInput, "zero read timeout"));
                    }
                    windows_select_timeout(timeout)?;
                }
                // SO_RCVTIMEO expiry leaves a Winsock connection in an
                // indeterminate state. Keep recv blocking and poll readiness
                // instead; writes retain their independent blocking timeout.
                stream.set_read_timeout(None)?;
                read_timeout.set(timeout);
                Ok(())
            }
        }
    }

    #[cfg(unix)]
    fn raw_fd(&self) -> std::os::fd::RawFd {
        use std::os::fd::AsRawFd;
        match self {
            Self::Unix(stream) => stream.as_raw_fd(),
            Self::Tcp { stream } => stream.as_raw_fd(),
        }
    }

    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match self {
            #[cfg(unix)]
            Self::Unix(stream) => stream.set_write_timeout(timeout),
            Self::Tcp { stream, .. } => stream.set_write_timeout(timeout),
        }
    }
}

impl Read for ConnectionStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            #[cfg(unix)]
            Self::Unix(stream) => stream.read(buffer),
            #[cfg(not(windows))]
            Self::Tcp { stream } => stream.read(buffer),
            #[cfg(windows)]
            Self::Tcp { stream, read_timeout, handshake_deadline } => {
                if buffer.is_empty() {
                    return Ok(0);
                }
                let timeout = match handshake_deadline.get() {
                    Some(deadline) => {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            return Err(io::Error::new(io::ErrorKind::TimedOut, "websocket handshake deadline"));
                        }
                        Some(read_timeout.get().map_or(remaining, |timeout| timeout.min(remaining)))
                    }
                    None => read_timeout.get(),
                };
                windows_wait_readable(stream, timeout)?;
                // This actor owns the only reader: readiness cannot be
                // consumed by another thread before this blocking recv.
                stream.read(buffer)
            }
        }
    }
}

#[cfg(windows)]
fn windows_select_timeout(timeout: Duration) -> io::Result<windows_sys::Win32::Networking::WinSock::TIMEVAL> {
    // Round up to avoid turning a positive sub-microsecond timeout into a
    // busy poll. TIMEVAL uses signed 32-bit seconds even on 64-bit Windows.
    let micros = (u64::from(timeout.subsec_nanos()) + 999) / 1_000;
    let seconds = timeout.as_secs().checked_add(micros / 1_000_000)
        .and_then(|seconds| i32::try_from(seconds).ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "read timeout exceeds Winsock TIMEVAL"))?;
    Ok(windows_sys::Win32::Networking::WinSock::TIMEVAL {
        tv_sec: seconds,
        tv_usec: (micros % 1_000_000) as i32,
    })
}

#[cfg(windows)]
fn windows_wait_readable(stream: &TcpStream, timeout: Option<Duration>) -> io::Result<()> {
    use std::os::windows::io::AsRawSocket;
    use windows_sys::Win32::Networking::WinSock::{select, WSAGetLastError, FD_SET, SOCKET_ERROR};
    let mut readers = FD_SET { fd_count: 1, fd_array: [0; 64] };
    readers.fd_array[0] = stream.as_raw_socket() as _;
    let timeout = timeout.map(windows_select_timeout).transpose()?;
    // The set and optional TIMEVAL stay alive for the synchronous call.
    // Winsock ignores nfds; only this single owned socket is registered.
    let result = unsafe {
        select(0, &mut readers, std::ptr::null_mut(), std::ptr::null_mut(),
            timeout.as_ref().map_or(std::ptr::null(), |timeout| timeout))
    };
    if result == SOCKET_ERROR {
        return Err(io::Error::from_raw_os_error(unsafe { WSAGetLastError() }));
    }
    if result == 0 {
        return Err(io::Error::new(io::ErrorKind::WouldBlock, "socket has no readable data"));
    }
    // EOF and reset are also readable; recv reports them normally. Never
    // hide a genuine transport failure such as 997 or 10054.
    Ok(())
}

impl Write for ConnectionStream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match self {
            #[cfg(unix)]
            Self::Unix(stream) => stream.write(buffer),
            Self::Tcp { stream, .. } => stream.write(buffer),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            #[cfg(unix)]
            Self::Unix(stream) => stream.flush(),
            Self::Tcp { stream, .. } => stream.flush(),
        }
    }
}

fn connect_websocket(
    endpoint: &AppServerEndpoint,
    timeout: Duration,
) -> Result<WebSocket<ConnectionStream>, AppServerClientError> {
    let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
        AppServerClientError::InvalidOptions(
            "app-server connect timeout exceeds the supported range".to_string(),
        )
    })?;
    let mut last_error = None;
    let (stream, request_url, bearer_token) = loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(last_error.unwrap_or_else(|| {
                AppServerClientError::Connect(
                    "timed out connecting to the app-server endpoint".to_string(),
                )
            }));
        }
        match connect_stream(endpoint, remaining) {
            Ok(connection) => break connection,
            Err(error) => {
                last_error = Some(error);
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    continue;
                }
                thread::sleep(CONNECT_RETRY_INTERVAL.min(remaining));
            }
        }
    };
    let handshake_timeout = deadline.saturating_duration_since(Instant::now());
    if handshake_timeout.is_zero() {
        return Err(AppServerClientError::Connect(
            "timed out before the app-server websocket handshake".to_string(),
        ));
    }
    #[cfg(windows)]
    {
        let ConnectionStream::Tcp { handshake_deadline, .. } = &stream;
        handshake_deadline.set(Some(deadline));
    }
    stream
        .set_read_timeout(Some(handshake_timeout))
        .map_err(|error| AppServerClientError::Connect(error.to_string()))?;
    stream
        .set_write_timeout(Some(handshake_timeout))
        .map_err(|error| AppServerClientError::Connect(error.to_string()))?;
    let mut request = request_url
        .into_client_request()
        .map_err(|error| AppServerClientError::InvalidEndpoint(error.to_string()))?;
    if let Some(token) = bearer_token {
        let value = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|error| AppServerClientError::InvalidEndpoint(error.to_string()))?;
        request.headers_mut().insert(AUTHORIZATION, value);
    }
    let (socket, response) =
        client_with_config(request, stream, Some(app_server_websocket_config()))
            .map_err(|error| AppServerClientError::Connect(error.to_string()))?;
    if response.status() != 101 {
        return Err(AppServerClientError::Connect(format!(
            "app-server websocket upgrade returned {}",
            response.status()
        )));
    }
    #[cfg(windows)]
    {
        let ConnectionStream::Tcp { handshake_deadline, .. } = socket.get_ref();
        handshake_deadline.set(None);
    }
    socket
        .get_ref()
        .set_read_timeout(Some(IDLE_SOCKET_PROBE_TIMEOUT))
        .map_err(|error| AppServerClientError::Connect(error.to_string()))?;
    Ok(socket)
}

fn app_server_websocket_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_frame_size(None)
        .max_message_size(None)
}

fn connect_stream(
    endpoint: &AppServerEndpoint,
    timeout: Duration,
) -> Result<(ConnectionStream, String, Option<String>), AppServerClientError> {
    match endpoint {
        #[cfg(unix)]
        AppServerEndpoint::UnixSocket { socket_path } => UnixStream::connect(socket_path)
            .map(|stream| {
                (
                    ConnectionStream::Unix(stream),
                    "ws://localhost/".to_string(),
                    None,
                )
            })
            .map_err(|error| {
                AppServerClientError::Connect(format!(
                    "failed to connect app-server Unix socket {}: {error}",
                    socket_path.display()
                ))
            }),
        AppServerEndpoint::LoopbackWebSocket { url, bearer_token } => {
            let addresses = loopback_websocket_addresses(url)?;
            let mut last_error = None;
            for address in addresses {
                match checked_operation!(Http, TcpStream::connect_timeout(&address, timeout)) {
                    Ok(stream) => {
                        return Ok((
                            ConnectionStream::tcp(stream),
                            url.clone(),
                            bearer_token.clone(),
                        ));
                    }
                    Err(error) => last_error = Some(error),
                }
            }
            Err(AppServerClientError::Connect(format!(
                "failed to connect app-server loopback websocket {url}: {}",
                last_error
                    .map(|error| error.to_string())
                    .unwrap_or_else(|| "no loopback addresses resolved".to_string())
            )))
        }
    }
}

fn loopback_websocket_addresses(url: &str) -> Result<Vec<SocketAddr>, AppServerClientError> {
    let parsed = Url::parse(url)
        .map_err(|error| AppServerClientError::InvalidEndpoint(error.to_string()))?;
    if parsed.scheme() != "ws"
        || parsed.path() != "/"
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return Err(AppServerClientError::InvalidEndpoint(
            "app-server endpoint must be a loopback ws://host:port URL".to_string(),
        ));
    }
    let port = parsed.port().ok_or_else(|| {
        AppServerClientError::InvalidEndpoint(
            "app-server loopback websocket requires an explicit port".to_string(),
        )
    })?;
    let host = parsed.host().ok_or_else(|| {
        AppServerClientError::InvalidEndpoint("app-server websocket omitted host".to_string())
    })?;
    let addresses = match host {
        Host::Ipv4(address) if address.is_loopback() => {
            vec![SocketAddr::new(IpAddr::V4(address), port)]
        }
        Host::Ipv6(address) if address.is_loopback() => {
            vec![SocketAddr::new(IpAddr::V6(address), port)]
        }
        Host::Domain(domain) if domain.eq_ignore_ascii_case("localhost") => (domain, port)
            .to_socket_addrs()
            .map_err(|error| AppServerClientError::InvalidEndpoint(error.to_string()))?
            .filter(|address| address.ip().is_loopback())
            .collect::<Vec<_>>(),
        Host::Ipv4(_) | Host::Ipv6(_) | Host::Domain(_) => {
            return Err(non_loopback_endpoint_error());
        }
    };
    if addresses.is_empty() {
        return Err(non_loopback_endpoint_error());
    }
    Ok(addresses)
}

fn non_loopback_endpoint_error() -> AppServerClientError {
    AppServerClientError::InvalidEndpoint(
        "cutex only permits local loopback app-server websocket endpoints".to_string(),
    )
}

fn run_actor(
    mut socket: WebSocket<ConnectionStream>,
    commands: ActorCommands,
    event_tx: EventSender,
    connection_failure: Arc<Mutex<Option<String>>>,
    history_activity: Arc<AtomicU64>,
    max_pending_requests: usize,
    idle_wakes: Option<Arc<AtomicU64>>,
) {
    let mut pending = HashMap::<RpcRequestIdKey, PendingRequest>::new();
    let mut notification_observer: Option<Box<dyn Fn(&AppServerEvent) + Send>> = None;
    let mut queued_command = None;
    let mut socket_read_timeout = IDLE_SOCKET_PROBE_TIMEOUT;
    let command_rx = &commands.rx;
    #[cfg(unix)]
    let readiness = commands.wake.as_ref();
    #[cfg(not(unix))]
    let readiness: Option<&()> = None;
    let disconnect_reason = 'actor: loop {
        let mut drained = false;
        for _ in 0..MAX_COMMANDS_PER_TICK {
            let command = match queued_command.take() {
                Some(command) => Ok(command),
                None => command_rx.try_recv(),
            };
            match command {
                Ok(ActorCommand::ObserveNotifications(observer)) => notification_observer = Some(observer),
                Ok(ActorCommand::Request {
                    id,
                    method,
                    message,
                    deadline,
                    response_tx,
                    response_observer,
                }) => {
                    if deadline <= Instant::now() {
                        let _ = response_tx.try_send(Err(AppServerClientError::Timeout { method }));
                        continue;
                    }
                    let request_id = match RpcRequestIdKey::from_value(&id) {
                        Ok(request_id) => request_id,
                        Err(error) => {
                            let _ = response_tx.try_send(Err(error));
                            continue;
                        }
                    };
                    if pending.contains_key(&request_id) {
                        let _ = response_tx.try_send(Err(AppServerClientError::RequestIdInUse(
                            format!("app-server request id {} is already pending", id),
                        )));
                        continue;
                    }
                    // Preserve the observer bound while reserving admission
                    // for interruption of a stalled turn. An observer-free
                    // interrupt is removed at its own deadline, never retained.
                    expire_pending_requests(&mut pending);
                    let interrupt = method == "turn/interrupt" && response_observer.is_none();
                    if pending.len() >= max_pending_requests && !interrupt {
                        let _ = response_tx.try_send(Err(AppServerClientError::Backpressure("pending requests")));
                        continue;
                    }
                    // Reads used to build or inspect history are not writes.
                    // Unfamiliar methods invalidate conservatively.
                    if !matches!(method.as_str(), "thread/read" | "thread/turns/list" | "thread/items/list") {
                        history_activity.fetch_add(1, Ordering::AcqRel);
                    }
                    pending.insert(
                        request_id,
                        PendingRequest {
                            method,
                            deadline,
                            response_tx,
                            response_observer,
                            timed_out: false,
                        },
                    );
                    if let Err(error) = send_json(&mut socket, &message) {
                        break 'actor error.to_string();
                    }
                }
                Ok(ActorCommand::Send(message)) => {
                    history_activity.fetch_add(1, Ordering::AcqRel);
                    if let Err(error) = send_json(&mut socket, &message) {
                        break 'actor error.to_string();
                    }
                }
                Ok(ActorCommand::Write {
                    message,
                    response_tx,
                }) => {
                    history_activity.fetch_add(1, Ordering::AcqRel);
                    match send_json(&mut socket, &message) {
                        Ok(()) => {
                            let _ = response_tx.try_send(Ok(()));
                        }
                        Err(error) => {
                            let reason = error.to_string();
                            let _ = response_tx.try_send(Err(error));
                            break 'actor reason;
                        }
                    }
                }
                Ok(ActorCommand::Shutdown) => break 'actor "client shutdown".to_string(),
                Err(TryRecvError::Empty) => {
                    drained = true;
                    break;
                }
                Err(TryRecvError::Disconnected) => {
                    break 'actor "all app-server handles were dropped".to_string();
                }
            }
        }

        expire_pending_requests(&mut pending);
        // With readiness waits the socket read only collects what is already
        // there; the wait itself happens in poll(2) below.
        let desired_read_timeout = if readiness.is_some() || pending.values().all(|request| request.timed_out) {
            IDLE_SOCKET_PROBE_TIMEOUT
        } else {
            ACTIVE_SOCKET_POLL_INTERVAL
        };
        if socket_read_timeout != desired_read_timeout {
            if let Err(error) = socket
                .get_ref()
                .set_read_timeout(Some(desired_read_timeout))
            {
                break 'actor error.to_string();
            }
            socket_read_timeout = desired_read_timeout;
        }
        let socket_activity = match socket.read() {
            Ok(Message::Text(text)) => {
                let raw = match serde_json::from_str::<Value>(text.as_ref()) {
                    Ok(raw) => raw,
                    Err(error) => {
                        if !emit_event(
                            &event_tx,
                            AppServerEvent::ProtocolViolation {
                                message: format!("invalid app-server JSON: {error}"),
                            },
                        ) {
                            break 'actor "app-server event consumer disconnected".to_string();
                        }
                        continue;
                    }
                };
                match classify_inbound(raw) {
                    Ok(InboundMessage::Response(response)) => {
                        let id = response.id.clone();
                        let request_id = match RpcRequestIdKey::from_value(&id) {
                            Ok(request_id) => request_id,
                            Err(error) => {
                                if !emit_event(
                                    &event_tx,
                                    AppServerEvent::ProtocolViolation {
                                        message: error.to_string(),
                                    },
                                ) {
                                    break 'actor "app-server event consumer disconnected"
                                        .to_string();
                                }
                                continue;
                            }
                        };
                        let Some(mut pending_request) = pending.remove(&request_id) else {
                            if !emit_event(
                                &event_tx,
                                AppServerEvent::ProtocolViolation {
                                    message: format!(
                                        "app-server returned response for unknown request id {id}"
                                    ),
                                },
                            ) {
                                break 'actor "app-server event consumer disconnected".to_string();
                            }
                            continue;
                        };
                        if let Some(observer) = pending_request.response_observer.take() {
                            (observer.callback)(&response);
                        }
                        let _ = pending_request.response_tx.try_send(Ok(response));
                    }
                    Ok(InboundMessage::Notification(notification)) => {
                        history_activity.fetch_add(1, Ordering::AcqRel);
                        if event_tx.notification_filter.is_some_and(|method| method != notification.method) {
                            continue;
                        }
                        if matches!(notification.method.as_str(), "item/started" | "item/completed" | "thread/started" | "claude/task/updated") {
                            if let Some(observer) = &notification_observer { observer(&AppServerEvent::Notification(notification.clone())); }
                        }
                        if event_tx.send_inner(AppServerEvent::Notification(notification), text.len(), false).is_err() {
                            break 'actor "app-server event consumer disconnected".to_string();
                        }
                    }
                    Ok(InboundMessage::ServerRequest(request)) => {
                        if event_tx.notification_filter.is_some() {
                            continue;
                        }
                        if event_tx.send_inner(AppServerEvent::ServerRequest(request), text.len(), false).is_err() {
                            break 'actor "app-server event consumer disconnected".to_string();
                        }
                    }
                    Err(error) => {
                        if !emit_event(
                            &event_tx,
                            AppServerEvent::ProtocolViolation {
                                message: error.to_string(),
                            },
                        ) {
                            break 'actor "app-server event consumer disconnected".to_string();
                        }
                    }
                }
                true
            }
            Ok(Message::Ping(payload)) => {
                if let Err(error) = socket.send(Message::Pong(payload)) {
                    break 'actor error.to_string();
                }
                true
            }
            Ok(Message::Close(frame)) => {
                break 'actor format!("app-server closed the websocket: {frame:?}");
            }
            Ok(Message::Binary(_)) | Ok(Message::Frame(_)) => {
                if !emit_event(
                    &event_tx,
                    AppServerEvent::ProtocolViolation {
                        message: "app-server sent an unsupported non-text frame".to_string(),
                    },
                ) {
                    break 'actor "app-server event consumer disconnected".to_string();
                }
                true
            }
            Ok(Message::Pong(_)) => true,
            Err(tungstenite::Error::Io(error))
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                false
            }
            Err(tungstenite::Error::ConnectionClosed | tungstenite::Error::AlreadyClosed) => {
                break 'actor "app-server websocket closed".to_string();
            }
            Err(error) => break 'actor error.to_string(),
        };
        #[cfg(unix)]
        if let Some(wake) = readiness {
            // Sleep until the runtime writes, a caller queues a command (or
            // drops the last handle), or the next pending deadline is due.
            if !socket_activity && drained {
                match wait_readable(socket.get_ref(), wake, next_pending_due(&pending)) {
                    Ok(true) => {}
                    Ok(false) => {
                        if let Some(counter) = &idle_wakes {
                            counter.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Err(error) => break 'actor error.to_string(),
                }
            }
            continue;
        }
        if pending.values().all(|request| request.timed_out) && !socket_activity {
            match checked_operation!(ThreadWait, command_rx.recv_timeout(ACTOR_POLL_INTERVAL)) {
                Ok(command) => queued_command = Some(command),
                Err(RecvTimeoutError::Timeout) => {
                    if let Some(counter) = &idle_wakes {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err(RecvTimeoutError::Disconnected) => {
                    break 'actor "all app-server handles were dropped".to_string();
                }
            }
        }
    };

    // Publish before waking RPC callers or notifying the event consumer, so
    // recovery never depends on that consumer reaching the tail of its queue.
    *connection_failure.lock().unwrap_or_else(|e| e.into_inner()) = Some(disconnect_reason.clone());
    if let Some(observer) = &notification_observer {
        observer(&AppServerEvent::Disconnected { reason: disconnect_reason.clone() });
    }
    for (_, request) in pending.drain() {
        let _ = request
            .response_tx
            .try_send(Err(AppServerClientError::Disconnected(
                disconnect_reason.clone(),
            )));
    }
    let _ = event_tx.try_send(AppServerEvent::Disconnected {
        reason: disconnect_reason,
    });
}

fn send_json(
    socket: &mut WebSocket<ConnectionStream>,
    message: &Value,
) -> Result<(), AppServerClientError> {
    let text = serde_json::to_string(message)
        .map_err(|error| AppServerClientError::Protocol(error.to_string()))?;
    socket
        .send(Message::Text(text.into()))
        .map_err(|error| AppServerClientError::Transport(error.to_string()))
}

/// When the actor must next run [`expire_pending_requests`]: the earliest
/// deadline of a request still awaited, or the end of a late-reply grace.
fn next_pending_due(pending: &HashMap<RpcRequestIdKey, PendingRequest>) -> Option<Instant> {
    pending
        .values()
        .filter_map(|request| {
            if !request.timed_out {
                Some(request.deadline)
            } else {
                request.response_observer.as_ref()
                    .and_then(|observer| observer.retain_after_timeout)
                    .map(|grace| request.deadline + grace)
            }
        })
        .min()
}

/// Wait until the app-server socket or the wake pipe is readable, or `due`.
/// Returns false only when `due` passed with nothing ready. A wake drains the
/// pipe; its end-of-file (every handle dropped) stays readable until the
/// actor observes the disconnected command channel.
#[cfg(unix)]
fn wait_readable(stream: &ConnectionStream, wake: &UnixStream, due: Option<Instant>) -> io::Result<bool> {
    use std::os::fd::AsRawFd;
    let timeout = match due {
        None => -1,
        Some(due) => {
            let remaining = due.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(false);
            }
            // Round up so the deadline has passed when poll returns.
            i32::try_from(remaining.as_millis().saturating_add(1)).unwrap_or(i32::MAX)
        }
    };
    let mut fds = [
        libc::pollfd { fd: stream.raw_fd(), events: libc::POLLIN, revents: 0 },
        libc::pollfd { fd: wake.as_raw_fd(), events: libc::POLLIN, revents: 0 },
    ];
    // SAFETY: two valid pollfd entries owned by this frame.
    let ready = checked_operation!(ThreadWait, unsafe { libc::poll(fds.as_mut_ptr(), 2, timeout) });
    if ready < 0 {
        let error = io::Error::last_os_error();
        return if error.kind() == io::ErrorKind::Interrupted { Ok(true) } else { Err(error) };
    }
    if fds[1].revents != 0 {
        let mut buffer = [0u8; 64];
        while matches!((&*wake).read(&mut buffer), Ok(read) if read > 0) {}
    }
    Ok(ready > 0)
}

fn expire_pending_requests(pending: &mut HashMap<RpcRequestIdKey, PendingRequest>) {
    let now = Instant::now();
    pending.retain(|_, request| {
        let expired = request.timed_out
            && request.response_observer.as_ref()
                .and_then(|observer| observer.retain_after_timeout)
                .is_some_and(|grace| now.saturating_duration_since(request.deadline) >= grace);
        if expired {
            eprintln!("app-server {} late response observer expired", request.method);
        }
        !expired
    });
    let expired = pending
        .iter()
        .filter_map(|(id, request)| {
            (!request.timed_out && request.deadline <= now).then_some(id.clone())
        })
        .collect::<Vec<_>>();
    for id in expired {
        if let Some(mut request) = pending.remove(&id) {
            let _ = request
                .response_tx
                .try_send(Err(AppServerClientError::Timeout {
                    method: request.method.clone(),
                }));
            if request.response_observer.is_some() {
                request.timed_out = true;
                pending.insert(id, request);
            }
        }
    }
}

fn emit_event(event_tx: &EventSender, event: AppServerEvent) -> bool {
    // Native output deltas can arrive faster than the management projection can
    // durably append them. Block the socket reader to apply transport
    // backpressure instead of treating a full local queue as a disconnection.
    event_tx.send(event).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use crate::test_support::short_socket_test_directory;

    #[test]
    fn member_startup_deadline_applies_to_a_clone_without_changing_the_runtime_handle() {
        let (command_tx, commands) = mpsc::sync_channel(1);
        let handle = AppServerHandle {
            initialize_response: Default::default(),
            request_hook: Default::default(),
            command_tx: command_tx.into(),
            next_id: Arc::new(AtomicU64::new(1)),
            history_activity: Default::default(),
            default_timeout: Duration::from_secs(1),
            startup_deadline: None,
            disconnect_reason: Arc::new(Mutex::new(None)),
        };
        let startup = handle.clone().with_startup_deadline(Some(Instant::now()));
        assert!(matches!(
            startup.request("thread/resume", json!({})),
            Err(AppServerClientError::Timeout { method }) if method == "thread/resume"
        ));
        assert!(matches!(commands.try_recv(), Err(mpsc::TryRecvError::Empty)));
        let worker = thread::spawn(move || {
            let _command = commands.recv_timeout(Duration::from_secs(1)).unwrap();
        });
        let _ = handle.request("thread/read", json!({}));
        worker.join().unwrap();
    }

    #[test]
    #[ignore = "private loopback startup comparison with a delayed handshake and two CPU workers"]
    fn member_startup_delayed_native_handshake_under_cpu_load() {
        struct Load {
            stop: Arc<std::sync::atomic::AtomicBool>,
            workers: Vec<JoinHandle<()>>,
        }
        impl Drop for Load {
            fn drop(&mut self) {
                self.stop.store(true, Ordering::Relaxed);
                for worker in self.workers.drain(..) {
                    worker.join().unwrap();
                }
            }
        }
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let workers = (0..2).map(|_| {
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let sum = (0..8192).fold(0u64, u64::wrapping_add);
                    std::hint::black_box(sum);
                }
            })
        }).collect();
        let _load = Load { stop, workers };
        const DELAY: Duration = Duration::from_secs(17);
        for startup in [false, true] {
            let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
            let address = listener.local_addr().unwrap();
            let fixture = thread::spawn(move || {
                let (stream, _) = listener.accept().unwrap();
                stream.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
                thread::sleep(DELAY);
                let socket = tungstenite::accept(stream);
                if !startup {
                    return;
                }
                let mut socket = socket.unwrap();
                let initialize: Value = serde_json::from_str(socket.read().unwrap().to_text().unwrap()).unwrap();
                assert_eq!(initialize["method"], "initialize");
                socket.send(Message::Text(json!({"id":initialize["id"],"result":{}}).to_string().into())).unwrap();
                let initialized: Value = serde_json::from_str(socket.read().unwrap().to_text().unwrap()).unwrap();
                assert_eq!(initialized["method"], "initialized");
            });
            let mut options = AppServerClientOptions::new(AppServerEndpoint::LoopbackWebSocket {
                url: format!("ws://{address}"),
                bearer_token: None,
            });
            let started = Instant::now();
            options.startup_deadline = startup.then_some(started + super::super::startup::NATIVE_STARTUP_TIMEOUT);
            let client = AppServerClient::connect(options);
            let elapsed = started.elapsed();
            eprintln!("native startup fixture startup_budget={startup} elapsed_ms={} connected={}", elapsed.as_millis(), client.is_ok());
            if startup {
                assert!(client.is_ok(), "startup connection failed after {elapsed:?}");
                assert!(elapsed >= DELAY && elapsed < super::super::startup::NATIVE_STARTUP_TIMEOUT);
            } else {
                assert!(client.is_err());
                assert!(elapsed < DELAY);
            }
            fixture.join().unwrap();
        }
    }

    #[test]
    fn pending_observers_are_bounded_without_losing_late_replies() {
        fn read_json(socket: &mut WebSocket<TcpStream>) -> Value {
            let Message::Text(text) = socket.read().unwrap() else { panic!("expected JSON request") };
            serde_json::from_str(text.as_ref()).unwrap()
        }
        fn write_json(socket: &mut WebSocket<TcpStream>, value: Value) {
            socket.send(Message::Text(value.to_string().into())).unwrap();
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (seen_tx, seen_rx) = mpsc::sync_channel(1);
        let (release_tx, release_rx) = mpsc::sync_channel(1);
        let peer = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut socket = tungstenite::accept(stream).unwrap();
            let first = read_json(&mut socket);
            let second = read_json(&mut socket);
            assert_eq!(first["id"], 1);
            assert_eq!(second["id"], 2);
            seen_tx.send(()).unwrap();
            let control = read_json(&mut socket);
            assert_eq!(control["method"], "turn/interrupt");
            write_json(&mut socket, json!({"id":5,"result":{"interrupted":true}}));
            release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            write_json(&mut socket, json!({"id":1,"result":{"late":true}}));
            let after = read_json(&mut socket);
            assert_eq!(after["id"], 4, "the rejected third call must never reach native");
            write_json(&mut socket, json!({"id":4,"result":{"ok":true}}));
            let _ = socket.read();
        });
        let endpoint = AppServerEndpoint::LoopbackWebSocket { url:format!("ws://127.0.0.1:{port}/"), bearer_token:None };
        let socket = connect_websocket(&endpoint, Duration::from_secs(2)).unwrap();
        let (command_tx, command_rx) = mpsc::sync_channel(8);
        let (event_tx, event_rx) = event_channel(4, Arc::new(EventQueueMetrics::default()));
        let disconnect_reason = Arc::new(Mutex::new(None));
        let actor_reason = disconnect_reason.clone();
        let history_activity = Arc::<AtomicU64>::default();
        let actor_activity = history_activity.clone();
        let actor = thread::spawn(move || run_actor(socket, command_rx.into(), event_tx, actor_reason, actor_activity, 2, None));
        let handle = AppServerHandle { command_tx: command_tx.into(), request_hook:Default::default(), initialize_response:Default::default(),
            next_id:Arc::new(AtomicU64::new(1)), history_activity, default_timeout:Duration::from_secs(1), startup_deadline:None, disconnect_reason };
        let (observed_tx, observed_rx) = mpsc::sync_channel(2);
        for id in 1..=2 {
            let observed = observed_tx.clone();
            let result = handle.request_rpc_message_observed(json!({"id":id,"method":"fixture/no-reply","params":{}}),
                Duration::from_millis(50), Some(Box::new(move |_| { observed.send(id).unwrap(); })));
            assert!(matches!(result, Err(AppServerClientError::Timeout { .. })));
        }
        seen_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let rejected = handle.request_rpc_message_observed(json!({"id":3,"method":"fixture/refused","params":{}}), Duration::from_secs(1), Some(Box::new(|_| panic!("rejected request cannot complete"))));
        assert!(matches!(rejected, Err(AppServerClientError::Backpressure("pending requests"))));
        let control = handle.request_raw_message_with_timeout(json!({"id":5,"method":"turn/interrupt","params":{}}), Duration::from_secs(1)).unwrap();
        assert_eq!(control["result"]["interrupted"], true);
        release_tx.send(()).unwrap();
        assert_eq!(observed_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
        let after = handle.request_raw_message_with_timeout(json!({"id":4,"method":"fixture/after-late","params":{}}), Duration::from_secs(1)).unwrap();
        assert_eq!(after["result"]["ok"], true);
        handle.shutdown().unwrap();
        drop(event_rx);
        actor.join().unwrap();
        peer.join().unwrap();
    }

    // Synthetic peer: r52.4 normally queues initialize's response before its
    // initial notifications. Deliberately permit the opposite order here to
    // prove the control constructor does not depend on that server ordering.
    fn initialize_burst_peer(count: usize, before_response: bool, reject: bool)
        -> (AppServerClientOptions, Receiver<()>, JoinHandle<()>)
    {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (closed, done) = mpsc::sync_channel(1);
        let peer = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            stream.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut socket = tungstenite::accept(stream).unwrap();
            let Message::Text(request) = socket.read().unwrap() else { panic!("initialize") };
            let request: Value = serde_json::from_str(request.as_ref()).unwrap();
            assert_eq!(request["method"], "initialize");
            let response = if reject {
                json!({"id":request["id"],"error":{"code":-32600,"message":"fixture rejects initialize"}})
            } else {
                json!({"id":request["id"],"result":{"fixture":true}})
            };
            if !before_response {
                socket.send(Message::Text(response.to_string().into())).unwrap();
            }
            for sequence in 0..count {
                socket.send(Message::Text(json!({"method":"test/initial","params":{"sequence":sequence}}).to_string().into())).unwrap();
            }
            socket.send(Message::Text(json!({"id":"initial-approval","method":"test/approval","params":{}}).to_string().into())).unwrap();
            if before_response {
                socket.send(Message::Text(response.to_string().into())).unwrap();
            }
            loop {
                match socket.read() {
                    Ok(Message::Text(text)) => {
                        let message: Value = serde_json::from_str(text.as_ref()).unwrap();
                        match message["method"].as_str() {
                            Some("initialized") => assert!(!reject),
                            Some("test/after-init") => {
                                socket.send(Message::Text(json!({"id":message["id"],"result":{"ok":true}}).to_string().into())).unwrap();
                            }
                            _ => panic!("unexpected response or request: {message}"),
                        }
                    }
                    Ok(Message::Close(_)) | Err(tungstenite::Error::ConnectionClosed)
                    | Err(tungstenite::Error::Protocol(_)) => break,
                    Err(tungstenite::Error::Io(error)) => {
                        assert!(!matches!(error.kind(), io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock));
                        break;
                    }
                    other => panic!("unexpected frame: {other:?}"),
                }
            }
            closed.send(()).unwrap();
        });
        let mut options = AppServerClientOptions::new(AppServerEndpoint::LoopbackWebSocket {
            url: format!("ws://127.0.0.1:{port}/"), bearer_token: None,
        });
        options.request_timeout = Duration::from_secs(2);
        (options, done, peer)
    }

    #[test]
    fn control_initialize_drains_notifications_before_response() {
        let (options, done, peer) = initialize_burst_peer(DEFAULT_EVENT_CAPACITY * 2, true, false);
        let client = AppServerClient::connect_rpc_only(options).unwrap();
        assert_eq!(client.initialize_response(), &json!({"fixture":true}));
        assert_eq!(client.handle().initialize_response(), Some(client.initialize_response()));
        assert_eq!(client.handle().request("test/after-init", json!({})).unwrap(), json!({"ok":true}));
        drop(client);
        done.recv_timeout(Duration::from_secs(5)).expect("control initialization threads stopped");
        peer.join().unwrap();
    }

    #[test]
    fn control_initialize_late_drainer_baseline_times_out() {
        let (mut options, done, peer) = initialize_burst_peer(DEFAULT_EVENT_CAPACITY * 2, true, false);
        options.request_timeout = Duration::from_millis(200);
        // Exact old control order: the drainer cannot start until connect returns.
        let result = AppServerClient::connect(options).and_then(|mut client| {
            client.drain_control_events()?;
            Ok(client)
        });
        assert!(matches!(result, Err(AppServerClientError::Timeout { .. })));
        done.recv_timeout(Duration::from_secs(5)).expect("failed initialization closed transport");
        peer.join().unwrap();
    }

    #[test]
    fn control_initialize_rejection_stops_early_drainer() {
        let (options, done, peer) = initialize_burst_peer(DEFAULT_EVENT_CAPACITY * 2, true, true);
        assert!(matches!(AppServerClient::connect_rpc_only(options), Err(AppServerClientError::Rpc(_))));
        done.recv_timeout(Duration::from_secs(5)).expect("rejected initialize closed transport");
        peer.join().unwrap();
    }

    #[test]
    fn control_initialize_response_first_burst_keeps_rpc_live() {
        let (options, done, peer) = initialize_burst_peer(DEFAULT_EVENT_CAPACITY * 2, false, false);
        let client = AppServerClient::connect_rpc_only(options).unwrap();
        assert_eq!(client.handle().request("test/after-init", json!({})).unwrap(), json!({"ok":true}));
        drop(client);
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        peer.join().unwrap();
    }

    #[test]
    fn control_initialize_does_not_change_owner_initial_events() {
        let (options, done, peer) = initialize_burst_peer(8, true, false);
        let client = AppServerClient::connect(options).unwrap();
        for sequence in 0..8 {
            let Some(AppServerEvent::Notification(event)) = client.recv_event_timeout(Duration::from_secs(2)).unwrap() else { panic!("initial owner notification") };
            assert_eq!(event.params.unwrap()["sequence"], sequence);
        }
        let Some(AppServerEvent::ServerRequest(request)) = client.recv_event_timeout(Duration::from_secs(2)).unwrap() else { panic!("initial owner request") };
        assert_eq!(request.id, json!("initial-approval"));
        drop(client);
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        peer.join().unwrap();
    }

    /// The peer sends more than a full event queue *before* replying to each
    /// RPC, as a busy runtime can do on a cached control subscription.
    fn notification_burst_peer(rounds: usize, count: usize, payload_bytes: usize) -> (AppServerClientOptions, JoinHandle<()>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let worker = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            stream.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
            let mut socket = tungstenite::accept(stream).unwrap();
            let mut read_json = || -> Value {
                loop {
                    if let Message::Text(text) = socket.read().unwrap() {
                        break serde_json::from_str(text.as_ref()).unwrap();
                    }
                }
            };
            let initialize = read_json();
            socket.send(Message::Text(json!({"id":initialize["id"],"result":{}}).to_string().into())).unwrap();
            let Message::Text(initialized) = socket.read().unwrap() else { panic!("initialized") };
            assert_eq!(serde_json::from_str::<Value>(initialized.as_ref()).unwrap()["method"], "initialized");
            for round in 0..rounds {
                let Message::Text(request) = socket.read().unwrap() else { panic!("request") };
                let request: Value = serde_json::from_str(request.as_ref()).unwrap();
                // No approval response may be sent by this secondary consumer.
                assert_eq!(request["method"], "test/control");
                let payload = "x".repeat(payload_bytes);
                for sequence in 0..count {
                    socket.send(Message::Text(json!({"method":"test/delta","params":{"sequence":sequence,"payload":payload}}).to_string().into())).unwrap();
                }
                socket.send(Message::Text(json!({"id":format!("approval-{round}"),"method":"test/approval","params":{}}).to_string().into())).unwrap();
                socket.send(Message::Text(json!({"id":request["id"],"result":{"round":round}}).to_string().into())).unwrap();
            }
            // Drop must terminate both local threads and close the transport.
            match socket.read() {
                Ok(Message::Close(_)) | Err(tungstenite::Error::Protocol(_))
                | Err(tungstenite::Error::ConnectionClosed) => {}
                Err(tungstenite::Error::Io(error)) => assert!(!matches!(error.kind(), io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock)),
                result => panic!("expected transport close, got {result:?}"),
            }
        });
        let mut options = AppServerClientOptions::new(AppServerEndpoint::LoopbackWebSocket {
            url: format!("ws://127.0.0.1:{port}/"), bearer_token: None,
        });
        options.request_timeout = Duration::from_secs(5);
        (options, worker)
    }

    #[test]
    fn rpc_only_control_drain_keeps_replies_live_past_full_event_queue() {
        let (options, peer) = notification_burst_peer(2, DEFAULT_EVENT_CAPACITY * 2, 0);
        let mut client = AppServerClient::connect(options).unwrap();
        client.drain_control_events().unwrap();
        assert!(client.recv_event_timeout(Duration::ZERO).is_err());
        for round in 0..2 {
            assert_eq!(client.handle().request("test/control", json!({})).unwrap(), json!({"round":round}));
        }
        drop(client);
        peer.join().unwrap();
    }

    #[test]
    fn owner_receiver_still_backpressures_and_preserves_all_events() {
        let (options, peer) = notification_burst_peer(1, DEFAULT_EVENT_CAPACITY * 2, 0);
        let client = AppServerClient::connect(options).unwrap();
        // One timed-out call: its eventual late response can legitimately
        // produce an unknown-response diagnostic after these preserved events.
        {
            assert!(matches!(client.handle().request_with_timeout("test/control", json!({}), Duration::from_millis(200)), Err(AppServerClientError::Timeout { .. })));
            for sequence in 0..DEFAULT_EVENT_CAPACITY * 2 {
                let Some(AppServerEvent::Notification(notification)) = client.recv_event_timeout(Duration::from_secs(5)).unwrap() else { panic!("notification") };
                assert_eq!(notification.params.unwrap()["sequence"], sequence);
            }
            assert!(matches!(client.recv_event_timeout(Duration::from_secs(5)).unwrap(), Some(AppServerEvent::ServerRequest(_))));
        }
        drop(client);
        peer.join().unwrap();
    }

    #[test]
    fn bootstrap_rpcs_keep_count_limit_until_owner_starts_reading() {
        let (options, peer) = notification_burst_peer(2, 3, EVENT_QUEUE_WIRE_BUDGET / 3);
        let client = AppServerClient::connect(options).unwrap();
        for round in 0..2 {
            assert_eq!(client.handle().request("test/control", json!({})).unwrap(), json!({"round":round}));
        }
        for round in 0..2 {
            for sequence in 0..3 {
                let Some(AppServerEvent::Notification(event)) = client.recv_event_timeout(Duration::from_secs(5)).unwrap() else {
                    panic!("expected bootstrap notification");
                };
                assert_eq!(event.params.unwrap()["sequence"], sequence);
            }
            let Some(AppServerEvent::ServerRequest(approval)) = client.recv_event_timeout(Duration::from_secs(5)).unwrap() else {
                panic!("expected bootstrap approval");
            };
            assert_eq!(approval.id, format!("approval-{round}"));
        }
        assert!(!client.event_receiver().unwrap().budget.defer_limit.load(Ordering::Relaxed));
        drop(client);
        peer.join().unwrap();
    }

    #[test]
    fn external_input_hint_connection_keeps_hints_without_duplicate_payloads() {
        let (options, peer) = notification_burst_peer(1, 3, EVENT_QUEUE_WIRE_BUDGET / 3);
        let hints = AppServerClient::connect_with_hints(options, "test/hint").unwrap();
        assert_eq!(hints.handle().request("test/control", json!({})).unwrap(), json!({"round":0}));
        assert!(hints.recv_event_timeout(Duration::ZERO).unwrap().is_none());
        drop(hints);
        peer.join().unwrap();

        let (options, done, peer) = initialize_burst_peer(2, true, false);
        let hints = AppServerClient::connect_with_hints(options, "test/initial").unwrap();
        for sequence in 0..2 {
            let Some(AppServerEvent::Notification(hint)) = hints.recv_event_timeout(Duration::from_secs(5)).unwrap() else {
                panic!("expected matching hint");
            };
            assert_eq!(hint.params.unwrap()["sequence"], sequence);
        }
        assert!(hints.recv_event_timeout(Duration::ZERO).unwrap().is_none());
        drop(hints);
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        peer.join().unwrap();
    }

    #[test]
    fn native_wire_backpressure_preserves_notifications_and_approval() {
        let (options, peer) = notification_burst_peer(1, 3, EVENT_QUEUE_WIRE_BUDGET / 3);
        let client = AppServerClient::connect(options).unwrap();
        assert!(client.recv_event_timeout(Duration::ZERO).unwrap().is_none());
        // The three messages exceed the wire budget but are far below the
        // count limit. The third notification blocks reading the RPC reply.
        let stalled = client.handle().request_with_timeout("test/control", json!({}), Duration::from_secs(1));
        assert!(matches!(stalled, Err(AppServerClientError::Timeout { .. })));
        let budget = &client.event_receiver().unwrap().budget;
        let deadline = Instant::now() + Duration::from_secs(5);
        let queued_bytes = loop {
            let state = budget.state.lock().unwrap();
            if state.waiting_for_bytes {
                break state.wire_bytes;
            }
            drop(state);
            assert!(Instant::now() < deadline, "this connection must reach its byte limit");
            thread::yield_now();
        };
        assert!((2 * (EVENT_QUEUE_WIRE_BUDGET / 3)..=EVENT_QUEUE_WIRE_BUDGET).contains(&queued_bytes));
        let (healthy_options, healthy_done, healthy_peer) = initialize_burst_peer(1, false, false);
        let started = Instant::now();
        let healthy = AppServerClient::connect_rpc_only(healthy_options).unwrap();
        assert_eq!(healthy.handle().request("test/after-init", json!({})).unwrap(), json!({"ok":true}));
        eprintln!("unrelated loopback connection initialized and served RPC in {:?}", started.elapsed());
        for sequence in 0..3 {
            let Some(AppServerEvent::Notification(event)) = client.recv_event_timeout(Duration::from_secs(5)).unwrap() else {
                panic!("expected native notification");
            };
            let params = event.params.unwrap();
            assert_eq!(params["sequence"], sequence);
            assert_eq!(params["payload"].as_str().unwrap().len(), EVENT_QUEUE_WIRE_BUDGET / 3);
        }
        let Some(AppServerEvent::ServerRequest(approval)) = client.recv_event_timeout(Duration::from_secs(5)).unwrap() else {
            panic!("expected native approval");
        };
        assert_eq!(approval.id, "approval-0");
        drop((client, healthy));
        peer.join().unwrap();
        healthy_done.recv_timeout(Duration::from_secs(5)).unwrap();
        healthy_peer.join().unwrap();
    }

    #[test]
    fn control_drain_drop_releases_saturated_receiver_and_actor() {
        let (command_tx, _command_rx) = mpsc::sync_channel(1);
        let metrics = Arc::new(EventQueueMetrics::default());
        let (events, receiver) = event_channel(1, metrics.clone());
        events.send(diagnostic_event("fill")).unwrap();
        let actor = thread::spawn(move || {
            while events.send(diagnostic_event("continual producer")).is_ok() {}
        });
        wait_for_pending_send(&metrics);
        let mut client = AppServerClient {
            handle: AppServerHandle {
                command_tx: command_tx.into(), next_id: Arc::new(AtomicU64::new(1)),
                history_activity: Default::default(),
                default_timeout: Duration::from_secs(1),
                startup_deadline: None,
                disconnect_reason: Arc::new(Mutex::new(None)),
                initialize_response: Default::default(),
                request_hook: Default::default(),
            },
            event_rx: Some(receiver), control_drain: None,
            actor: Some(actor), initialize_response: json!({}),
        };
        client.drain_control_events().unwrap();
        let (done, completed) = mpsc::sync_channel(1);
        let dropper = thread::spawn(move || { drop(client); done.send(()).unwrap(); });
        completed.recv_timeout(Duration::from_secs(5)).expect("control receiver and actor stop");
        dropper.join().unwrap();
        assert_eq!(metrics.pending_sends.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.outstanding.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn control_drain_drop_with_full_command_queue_and_retained_handle() {
        let (command_tx, command_rx) = mpsc::sync_channel(1);
        command_tx.send(ActorCommand::Send(json!({}))).unwrap();
        let (events, receiver) = event_channel(1, Arc::new(EventQueueMetrics::default()));
        let (resume, paused) = mpsc::sync_channel(1);
        let actor = thread::spawn(move || {
            let _events = events;
            paused.recv().unwrap();
            assert!(matches!(command_rx.recv().unwrap(), ActorCommand::Send(_)));
            assert!(matches!(command_rx.recv().unwrap(), ActorCommand::Shutdown));
        });
        let mut client = AppServerClient {
            handle: AppServerHandle {
                command_tx: command_tx.into(), next_id: Arc::new(AtomicU64::new(1)),
                history_activity: Default::default(),
                default_timeout: Duration::from_secs(1),
                startup_deadline: None,
                disconnect_reason: Arc::new(Mutex::new(None)),
                initialize_response: Default::default(),
                request_hook: Default::default(),
            },
            event_rx: Some(receiver), control_drain: None,
            actor: Some(actor), initialize_response: json!({}),
        };
        client.drain_control_events().unwrap();
        let retained = client.handle();
        let (done, completed) = mpsc::sync_channel(1);
        let dropper = thread::spawn(move || { drop(client); done.send(()).unwrap(); });
        resume.send(()).unwrap();
        completed.recv_timeout(Duration::from_secs(5)).expect("shutdown despite retained handle");
        dropper.join().unwrap();
        drop(retained);
    }

    #[test]
    fn control_drain_does_not_consume_or_answer_owner_events() {
        fn initialize(stream: TcpStream) -> WebSocket<TcpStream> {
            stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            stream.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
            let mut socket = tungstenite::accept(stream).unwrap();
            let Message::Text(request) = socket.read().unwrap() else { panic!("initialize") };
            let request: Value = serde_json::from_str(request.as_ref()).unwrap();
            socket.send(Message::Text(json!({"id":request["id"],"result":{}}).to_string().into())).unwrap();
            let Message::Text(initialized) = socket.read().unwrap() else { panic!("initialized") };
            assert_eq!(serde_json::from_str::<Value>(initialized.as_ref()).unwrap()["method"], "initialized");
            socket
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let peer = thread::spawn(move || {
            let mut owner = initialize(listener.accept().unwrap().0);
            let mut control = initialize(listener.accept().unwrap().0);
            owner.send(Message::Text(json!({"method":"test/durable","params":{"sequence":1}}).to_string().into())).unwrap();
            owner.send(Message::Text(json!({"id":"owner-approval","method":"test/approval","params":{}}).to_string().into())).unwrap();
            for _ in 0..DEFAULT_EVENT_CAPACITY * 2 {
                control.send(Message::Text(json!({"method":"test/hint","params":{}}).to_string().into())).unwrap();
            }
            control.send(Message::Text(json!({"id":"control-copy","method":"test/approval","params":{}}).to_string().into())).unwrap();
            let Message::Text(request) = control.read().unwrap() else { panic!("control RPC") };
            let request: Value = serde_json::from_str(request.as_ref()).unwrap();
            assert_eq!(request["method"], "test/control");
            control.send(Message::Text(json!({"id":request["id"],"result":{}}).to_string().into())).unwrap();
            let Message::Text(reply) = owner.read().unwrap() else { panic!("owner reply") };
            let reply: Value = serde_json::from_str(reply.as_ref()).unwrap();
            assert_eq!(reply, json!({"id":"owner-approval","result":{"approved":true}}));
        });
        let options = || AppServerClientOptions::new(AppServerEndpoint::LoopbackWebSocket {
            url: format!("ws://127.0.0.1:{port}/"), bearer_token: None,
        });
        let owner = AppServerClient::connect(options()).unwrap();
        let mut control = AppServerClient::connect(options()).unwrap();
        control.drain_control_events().unwrap();
        control.handle().request_with_timeout("test/control", json!({}), Duration::from_secs(5)).unwrap();
        let Some(AppServerEvent::Notification(event)) = owner.recv_event_timeout(Duration::from_secs(5)).unwrap() else { panic!("owner durable event") };
        assert_eq!(event.method, "test/durable");
        let Some(AppServerEvent::ServerRequest(request)) = owner.recv_event_timeout(Duration::from_secs(5)).unwrap() else { panic!("owner approval") };
        owner.handle().respond_result(request.id, json!({"approved":true})).unwrap();
        peer.join().unwrap();
        drop(control);
        drop(owner);
    }

    fn diagnostic_event(message: &str) -> AppServerEvent {
        AppServerEvent::ProtocolViolation { message: message.to_owned() }
    }

    fn wait_for_pending_send(metrics: &EventQueueMetrics) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while metrics.pending_sends.load(Ordering::Relaxed) != 1 {
            assert!(Instant::now() < deadline, "sender must reach saturated channel");
            thread::yield_now();
        }
    }

    #[test]
    fn event_queue_metrics_guards_release_on_unwind() {
        let metrics = Arc::new(EventQueueMetrics::default());
        let result = std::panic::catch_unwind(|| {
            let _event = QueuedEvent::new(diagnostic_event("unwinding"), &metrics);
            metrics.pending_sends.fetch_add(1, Ordering::Relaxed);
            let _pending = PendingEventSend(&metrics);
            panic!("simulate unwind while owning send diagnostics");
        });
        assert!(result.is_err());
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot["outstandingEvents"], 0);
        assert_eq!(snapshot["pendingSendCalls"], 0);
        assert_eq!(snapshot["discardedEvents"], 1);
    }

    #[test]
    fn event_queue_metrics_receive_timeout_and_sender_disconnect() {
        let metrics = Arc::new(EventQueueMetrics::default());
        let (tx, rx) = event_channel(2, metrics.clone());
        assert!(matches!(rx.recv_timeout(Duration::ZERO), Err(RecvTimeoutError::Timeout)));
        tx.send(diagnostic_event("private-first")).unwrap();
        tx.try_send(diagnostic_event("private-second")).unwrap();
        assert_eq!(metrics.snapshot()["outstandingEvents"], 2);
        assert_eq!(metrics.snapshot()["pendingSendCalls"], 0);
        drop(tx);
        assert!(matches!(rx.recv().unwrap(), AppServerEvent::ProtocolViolation { message } if message == "private-first"));
        assert_eq!(metrics.snapshot()["outstandingEvents"], 1);
        assert!(matches!(rx.recv_timeout(Duration::ZERO).unwrap(), AppServerEvent::ProtocolViolation { message } if message == "private-second"));
        assert!(rx.recv().is_err());
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot["outstandingEvents"], 0);
        assert_eq!(snapshot["receivedEvents"], 2);
        assert_eq!(snapshot["discardedEvents"], 0);
        assert_eq!(snapshot["successfulSends"], 2);
        assert_eq!(snapshot["blockingSendCalls"], 1);
        assert_eq!(snapshot["bytesMeasured"], true);
        assert_eq!(snapshot["reservedWireBytes"], 0);
        assert_eq!(snapshot["countDefinition"], "outstanding_includes_send_attempts_buffered_events_and_receive_handoff_not_buffered_depth_pending_calls_may_overlap_received_events");
        assert!(!snapshot.to_string().contains("private"));
    }

    #[test]
    fn event_queue_metrics_full_try_send_and_receiver_drop_release_events() {
        let metrics = Arc::new(EventQueueMetrics::default());
        let (tx, rx) = event_channel(1, metrics.clone());
        tx.send(diagnostic_event("buffered")).unwrap();
        assert!(tx.try_send(diagnostic_event("full")).is_err());
        assert_eq!(metrics.snapshot()["outstandingEvents"], 1);
        assert_eq!(metrics.snapshot()["discardedEvents"], 1);
        drop(rx);
        assert!(tx.send(diagnostic_event("disconnected")).is_err());
        assert!(tx.try_send(diagnostic_event("terminal-disconnected")).is_err());
        drop(tx);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot["outstandingEvents"], 0);
        assert_eq!(snapshot["pendingSendCalls"], 0);
        assert_eq!(snapshot["receivedEvents"], 0);
        assert_eq!(snapshot["discardedEvents"], 4);
        assert_eq!(snapshot["successfulSends"], 1);
        assert_eq!(snapshot["failedSends"], 3);
    }

    #[test]
    fn event_queue_metrics_saturated_send_unblocks_on_receiver_drop() {
        let metrics = Arc::new(EventQueueMetrics::default());
        let (tx, rx) = event_channel(1, metrics.clone());
        tx.send(diagnostic_event("buffered")).unwrap();
        let sender = thread::spawn(move || tx.send(diagnostic_event("pending")));
        wait_for_pending_send(&metrics);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot["outstandingEvents"], 2);
        assert_eq!(snapshot["pendingSendCalls"], 1);
        assert_eq!(snapshot["successfulSends"], 1);
        drop(rx);
        assert!(sender.join().unwrap().is_err());
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot["outstandingEvents"], 0);
        assert_eq!(snapshot["pendingSendCalls"], 0);
        assert_eq!(snapshot["discardedEvents"], 2);
        assert_eq!(snapshot["failedSends"], 1);
        assert_eq!(snapshot["blockingSendCalls"], 2);
        assert!(snapshot["blockingSendTotalNs"].as_u64().unwrap()
            >= snapshot["blockingSendMaxNs"].as_u64().unwrap());
    }

    #[test]
    fn event_queue_metrics_saturated_send_resumes_in_order_on_receive() {
        let metrics = Arc::new(EventQueueMetrics::default());
        let (tx, rx) = event_channel(1, metrics.clone());
        tx.send(diagnostic_event("first")).unwrap();
        let sender = thread::spawn(move || tx.send(diagnostic_event("second")));
        wait_for_pending_send(&metrics);
        assert!(matches!(rx.recv().unwrap(), AppServerEvent::ProtocolViolation { message } if message == "first"));
        assert!(sender.join().unwrap().is_ok());
        assert_eq!(metrics.snapshot()["outstandingEvents"], 1);
        assert!(matches!(rx.recv().unwrap(), AppServerEvent::ProtocolViolation { message } if message == "second"));
        assert!(rx.recv().is_err());
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot["outstandingEvents"], 0);
        assert_eq!(snapshot["pendingSendCalls"], 0);
        assert_eq!(snapshot["receivedEvents"], 2);
        assert_eq!(snapshot["discardedEvents"], 0);
        assert_eq!(snapshot["successfulSends"], 2);
    }

    #[test]
    fn event_queue_byte_load_keeps_other_connections_moving() {
        const HOT_CONNECTIONS: usize = 8;
        const FRAME: usize = 256 * 1024;
        const BURST: usize = 64;
        let metrics = Arc::new(EventQueueMetrics::default());
        let mut hot = Vec::new();
        let started = Instant::now();
        let payload = "x".repeat(FRAME - 2);
        for _ in 0..HOT_CONNECTIONS {
            let (tx, rx) = event_channel(DEFAULT_EVENT_CAPACITY, metrics.clone());
            for index in 0..BURST {
                let result = tx.try_send(diagnostic_event(&format!("{index:02}{payload}")));
                assert_eq!(result.is_ok(), index < EVENT_QUEUE_WIRE_BUDGET / FRAME);
            }
            hot.push((tx, rx));
        }
        let reserved = metrics.reserved_wire_bytes.load(Ordering::Relaxed);
        assert_eq!(reserved, (HOT_CONNECTIONS * EVENT_QUEUE_WIRE_BUDGET) as u64);
        let (healthy_tx, healthy_rx) = event_channel(DEFAULT_EVENT_CAPACITY, metrics.clone());
        let healthy_started = Instant::now();
        for _ in 0..128 {
            healthy_tx.send(diagnostic_event("healthy")).unwrap();
            assert_eq!(healthy_rx.recv().unwrap(), diagnostic_event("healthy"));
        }
        let healthy_elapsed = healthy_started.elapsed();
        for (_, rx) in &hot {
            for index in 0..EVENT_QUEUE_WIRE_BUDGET / FRAME {
                let AppServerEvent::ProtocolViolation { message } = rx.recv().unwrap() else {
                    panic!("expected queued payload");
                };
                assert!(message.starts_with(&format!("{index:02}")));
            }
        }
        assert_eq!(metrics.reserved_wire_bytes.load(Ordering::Relaxed), 0);
        eprintln!(
            "native queue load: {HOT_CONNECTIONS} connections, {BURST} x {FRAME} B each, \
             {reserved} B reserved vs {} B admitted by the old count-only limit, \
             128 healthy round trips in {healthy_elapsed:?}, total {:?}",
            HOT_CONNECTIONS * BURST * FRAME,
            started.elapsed(),
        );
    }

    #[test]
    fn native_event_byte_wait_preserves_oversized_messages_and_can_close() {
        let metrics = Arc::new(EventQueueMetrics::default());
        let (tx, rx) = event_channel(4, metrics.clone());
        // Model one large native result and an approval behind it. Charge the
        // actual would-be wire size without needing a giant socket fixture.
        let oversized = EVENT_QUEUE_WIRE_BUDGET + 1;
        tx.send_inner(diagnostic_event("large result"), oversized, false).unwrap();
        let next = thread::spawn(move || {
            tx.send_inner(diagnostic_event("approval"), 32, false)?;
            Ok::<_, ()>(tx)
        });
        wait_for_pending_send(&metrics);
        assert_eq!(metrics.reserved_wire_bytes.load(Ordering::Relaxed), oversized as u64);
        assert_eq!(rx.recv().unwrap(), diagnostic_event("large result"));
        let tx = next.join().unwrap().unwrap();
        assert_eq!(rx.recv().unwrap(), diagnostic_event("approval"));

        tx.send_inner(diagnostic_event("large result 2"), oversized, false).unwrap();
        let next = thread::spawn(move || tx.send_inner(diagnostic_event("pending"), 32, false));
        wait_for_pending_send(&metrics);
        drop(rx);
        assert!(next.join().unwrap().is_err());
        assert_eq!(metrics.reserved_wire_bytes.load(Ordering::Relaxed), 0);
    }

    #[cfg(windows)]
    fn windows_test_socket_pair() -> (WebSocket<ConnectionStream>, WebSocket<TcpStream>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        let stream = ConnectionStream::tcp(client);
        stream.set_read_timeout(Some(Duration::from_millis(1))).unwrap();
        let ConnectionStream::Tcp { stream: tcp, .. } = &stream;
        assert_eq!(tcp.read_timeout().unwrap(), None, "Winsock recv must never time out during polling");
        server.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        (
            WebSocket::from_raw_socket(stream, tungstenite::protocol::Role::Client, None),
            WebSocket::from_raw_socket(server, tungstenite::protocol::Role::Server, None),
        )
    }

    #[cfg(windows)]
    fn assert_windows_idle(socket: &mut WebSocket<ConnectionStream>) {
        assert!(matches!(socket.read(), Err(tungstenite::Error::Io(error))
            if error.kind() == io::ErrorKind::WouldBlock));
    }

    #[cfg(windows)]
    fn windows_read_test_message(socket: &mut WebSocket<ConnectionStream>) -> tungstenite::Result<Message> {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            match socket.read() {
                Err(tungstenite::Error::Io(error))
                    if error.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline => {}
                result => return result,
            }
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_readiness_survives_idle_polls_then_notification_and_rpc() {
        let (mut client, mut server) = windows_test_socket_pair();
        for _ in 0..20 {
            assert_windows_idle(&mut client);
        }
        let notification = json!({"method": "test/notification", "params": {"ok": true}});
        server.send(Message::Text(notification.to_string().into())).unwrap();
        let message = windows_read_test_message(&mut client).unwrap().into_text().unwrap();
        assert_eq!(serde_json::from_str::<Value>(&message).unwrap(), notification);
        let request = json!({"id": 7, "method": "test/rpc", "params": {}});
        client.send(Message::Text(request.to_string().into())).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&server.read().unwrap().into_text().unwrap()).unwrap(), request);
        let response = json!({"id": 7, "result": "ready"});
        server.send(Message::Text(response.to_string().into())).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&windows_read_test_message(&mut client).unwrap().into_text().unwrap()).unwrap(), response);
    }

    #[cfg(windows)]
    #[test]
    fn windows_readiness_preserves_partial_and_fragmented_frames_across_polls() {
        let (mut client, mut server) = windows_test_socket_pair();
        // An incomplete header, then a complete non-final text fragment,
        // each separated by repeated idle reads, must retain parser state.
        server.get_mut().write_all(&[0x01]).unwrap();
        for _ in 0..3 { assert_windows_idle(&mut client); }
        server.get_mut().write_all(&[3, b'a', b'b', b'c']).unwrap();
        for _ in 0..3 { assert_windows_idle(&mut client); }
        // The final continuation's body also arrives in separate reads.
        server.get_mut().write_all(&[0x80, 3, b'd']).unwrap();
        for _ in 0..3 { assert_windows_idle(&mut client); }
        server.get_mut().write_all(b"ef").unwrap();
        assert_eq!(windows_read_test_message(&mut client).unwrap().into_text().unwrap().as_str(), "abcdef");
    }

    #[cfg(windows)]
    #[test]
    fn windows_readiness_reports_eof_instead_of_idle() {
        let (mut client, server) = windows_test_socket_pair();
        assert_windows_idle(&mut client);
        server.get_ref().shutdown(std::net::Shutdown::Both).unwrap();
        drop(server);
        match windows_read_test_message(&mut client) {
            Err(tungstenite::Error::Io(error)) => {
                assert!(!matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut));
            }
            Err(_) => {}
            Ok(message) => panic!("EOF must close the transport, got {message:?}"),
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_readiness_timeout_conversion_and_handshake_deadline() {
        let tiny = windows_select_timeout(Duration::from_nanos(1)).unwrap();
        assert_eq!((tiny.tv_sec, tiny.tv_usec), (0, 1));
        let carry = windows_select_timeout(Duration::from_nanos(999_999_999)).unwrap();
        assert_eq!((carry.tv_sec, carry.tv_usec), (1, 0));
        assert!(windows_select_timeout(Duration::from_secs(i32::MAX as u64 + 1)).is_err());
        let (mut client, _server) = windows_test_socket_pair();
        let ConnectionStream::Tcp { handshake_deadline, .. } = client.get_ref();
        handshake_deadline.set(Some(Instant::now()));
        assert!(matches!(client.read(), Err(tungstenite::Error::Io(error))
            if error.kind() == io::ErrorKind::TimedOut));
        assert!(client.get_ref().set_read_timeout(Some(Duration::ZERO)).is_err());
    }

    #[test]
    fn initialize_sends_extra_capabilities_without_overriding_standard_ones() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind test listener");
        let port = listener.local_addr().expect("listener address").port();
        fn next_text(socket: &mut WebSocket<TcpStream>) -> Value {
            loop {
                if let Message::Text(text) = socket.read().expect("read websocket") {
                    return serde_json::from_str(text.as_ref()).expect("parse JSON");
                }
            }
        }
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept client");
            let mut socket = tungstenite::accept(stream).expect("accept websocket");
            let initialize = next_text(&mut socket);
            let reply = json!({ "id": initialize["id"].clone(), "result": { "userAgent": "test" } });
            socket
                .send(Message::Text(reply.to_string().into()))
                .expect("write initialize response");
            assert_eq!(next_text(&mut socket)["method"], "initialized");
            initialize
        });
        let mut options = AppServerClientOptions::new(AppServerEndpoint::LoopbackWebSocket {
            url: format!("ws://127.0.0.1:{port}/"),
            bearer_token: None,
        });
        options.request_timeout = Duration::from_secs(5);
        options
            .extra_capabilities
            .insert("claudeInteractiveApprovals".to_string(), Value::Bool(true));
        options
            .extra_capabilities
            .insert("experimentalApi".to_string(), Value::Bool(false));
        let client = AppServerClient::connect(options).expect("connect client");
        let initialize = server.join().expect("server thread");
        assert_eq!(
            initialize["params"]["capabilities"],
            json!({
                "claudeInteractiveApprovals": true,
                "experimentalApi": true,
                "optOutNotificationMethods": [],
            })
        );
        drop(client);
    }

    #[test]
    fn websocket_endpoint_rejects_non_loopback_hosts() {
        for url in [
            "ws://example.com:1234/",
            "ws://10.0.0.5:1234/",
            "wss://localhost:1234/",
            "ws://localhost/",
            "ws://localhost:1234/path",
            "ws://user@localhost:1234/",
            "ws://localhost:1234/#fragment",
        ] {
            assert!(loopback_websocket_addresses(url).is_err(), "{url}");
        }
        assert!(loopback_websocket_addresses("ws://127.0.0.1:1234/").is_ok());
        assert!(loopback_websocket_addresses("ws://[::1]:1234/").is_ok());
    }

    #[test]
    fn handle_rejects_empty_methods_and_request_id_exhaustion() {
        let (command_tx, _command_rx) = mpsc::sync_channel(1);
        let handle = AppServerHandle {
            command_tx: command_tx.into(),
            next_id: Arc::new(AtomicU64::new(u64::MAX)),
            history_activity: Default::default(),
            default_timeout: Duration::from_secs(1),
            startup_deadline: None,
            disconnect_reason: Arc::new(Mutex::new(None)),
            initialize_response: Default::default(),
            request_hook: Default::default(),
        };

        assert!(matches!(
            handle.notify("", None),
            Err(AppServerClientError::Protocol(_))
        ));
        assert!(matches!(
            handle.request("thread/read", json!({ "threadId": "thread-1" })),
            Err(AppServerClientError::InvalidOptions(message))
                if message.contains("request id space")
        ));
    }

    #[test]
    fn expired_receipt_probe_does_not_enqueue_native_request() {
        let (command_tx, commands) = mpsc::sync_channel(1);
        let handle = AppServerHandle {
            command_tx: command_tx.into(),
            next_id: Arc::new(AtomicU64::new(1)),
            history_activity: Default::default(),
            default_timeout: Duration::from_secs(30),
            startup_deadline: None,
            disconnect_reason: Arc::new(Mutex::new(None)),
            initialize_response: Default::default(),
            request_hook: Default::default(),
        };
        let message = json!({"id": "deadline-test", "method": "thread/externalInput/status"});
        assert!(matches!(
            handle.request_raw_message_until(message, Instant::now()),
            Err(AppServerClientError::Timeout { .. })
        ));
        assert!(matches!(commands.try_recv(), Err(mpsc::TryRecvError::Empty)));
    }

    #[test]
    fn rpc_scope_bounds_the_actor_deadline_and_caller_wait() {
        let (command_tx, commands) = mpsc::sync_channel(1);
        let handle = AppServerHandle {
            command_tx: command_tx.into(),
            next_id: Arc::new(AtomicU64::new(1)),
            history_activity: Default::default(),
            default_timeout: Duration::from_secs(30),
            startup_deadline: None,
            disconnect_reason: Arc::new(Mutex::new(None)),
            initialize_response: Default::default(),
            request_hook: Default::default(),
        };
        let deadline = Instant::now() + Duration::from_secs(1);
        let caller = thread::spawn(move || {
            with_rpc_deadline(deadline, || {
                with_rpc_deadline(deadline + Duration::from_secs(1), || {
                    assert!(matches!(
                        handle.request("thread/turn/start", json!({})),
                        Err(AppServerClientError::Timeout { .. })
                    ));
                });
                assert!(matches!(
                    handle.request("thread/externalInput/status", json!({})),
                    Err(AppServerClientError::Timeout { .. })
                ));
            });
            assert_eq!(RPC_DEADLINE.with(|value| value.get()), None);
        });
        let ActorCommand::Request { deadline: actor_deadline, response_tx, .. } =
            commands.recv_timeout(Duration::from_secs(2)).unwrap()
        else {
            panic!("expected a request");
        };
        assert_eq!(actor_deadline, deadline);
        // Hold the reply sender open to model an actor behind a stalled runtime.
        caller.join().unwrap();
        drop(response_tx);
        assert!(matches!(commands.try_recv(), Err(mpsc::TryRecvError::Disconnected)));
    }

    #[test]
    fn client_drop_unblocks_actor_when_event_queue_is_saturated() {
        let (client, send_attempted_rx) = saturated_event_client_for_test();
        send_attempted_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("actor attempted saturated event send");

        let (drop_complete_tx, drop_complete_rx) = mpsc::sync_channel(1);
        let dropper = thread::spawn(move || {
            drop(client);
            drop_complete_tx
                .send(())
                .expect("signal completed client drop");
        });
        drop_complete_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("client drop must release a saturated event sender");
        dropper.join().expect("client drop thread");
    }

    #[cfg(unix)]
    #[test]
    fn actor_correlates_responses_and_preserves_unknown_events_and_requests() {
        use std::fs;
        use std::os::unix::net::UnixListener;

        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept client");
            let mut socket = tungstenite::accept(stream).expect("accept websocket");

            let initialize = read_json(&mut socket);
            assert_eq!(initialize["method"], "initialize");
            let initialize_id = initialize["id"].clone();
            write_json(
                &mut socket,
                json!({ "id": initialize_id, "result": { "userAgent": "test" } }),
            );
            assert_eq!(read_json(&mut socket)["method"], "initialized");

            let request = read_json(&mut socket);
            assert_eq!(request["method"], "thread/read");
            write_json(
                &mut socket,
                json!({
                    "method": "future/native/event",
                    "params": { "threadId": "thread-1", "unknown": true }
                }),
            );
            write_json(
                &mut socket,
                json!({ "id": request["id"].clone(), "result": { "thread": { "id": "thread-1" } } }),
            );
            write_json(
                &mut socket,
                json!({
                    "id": "approval-1",
                    "method": "item/commandExecution/requestApproval",
                    "params": { "threadId": "thread-1", "itemId": "item-1" }
                }),
            );
            let response = read_json(&mut socket);
            assert_eq!(response["id"], "approval-1");
            assert_eq!(response["result"]["decision"], "accept");
            assert!(response.get("futureResponseField").is_some());
        });

        let mut options = AppServerClientOptions::new(AppServerEndpoint::UnixSocket {
            socket_path: socket_path.clone(),
        });
        options.request_timeout = Duration::from_secs(2);
        let client = AppServerClient::connect(options).expect("connect client");
        assert_eq!(client.initialize_response()["userAgent"], "test");
        let response = client
            .handle()
            .request("thread/read", json!({ "threadId": "thread-1" }))
            .expect("thread/read response");
        assert_eq!(response["thread"]["id"], "thread-1");

        let notification = client
            .recv_event_timeout(Duration::from_secs(2))
            .expect("event receive")
            .expect("notification");
        let AppServerEvent::Notification(notification) = notification else {
            panic!("expected notification");
        };
        assert_eq!(notification.method, "future/native/event");
        assert_eq!(notification.raw["params"]["unknown"], true);

        let request = client
            .recv_event_timeout(Duration::from_secs(2))
            .expect("event receive")
            .expect("server request");
        let AppServerEvent::ServerRequest(request) = request else {
            panic!("expected server request");
        };
        client
            .handle()
            .respond_raw(json!({
                "id": request.id,
                "result": { "decision": "accept" },
                "futureResponseField": null
            }))
            .expect("respond to request");
        server.join().expect("server thread");
        drop(client);
        let _ = fs::remove_file(socket_path);
        fs::remove_dir(directory).expect("remove test directory");
    }

    #[cfg(unix)]
    #[test]
    fn actor_correlates_concurrent_responses_returned_out_of_order() {
        use std::fs;
        use std::os::unix::net::UnixListener;

        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept client");
            let mut socket = tungstenite::accept(stream).expect("accept websocket");
            initialize_test_connection(&mut socket);

            let first = read_json(&mut socket);
            let second = read_json(&mut socket);
            let mut requests = HashMap::new();
            requests.insert(
                first["method"].as_str().expect("first method").to_string(),
                first["id"].clone(),
            );
            requests.insert(
                second["method"]
                    .as_str()
                    .expect("second method")
                    .to_string(),
                second["id"].clone(),
            );
            write_json(
                &mut socket,
                json!({ "id": requests["thread/settings/update"].clone(), "result": { "kind": "settings" } }),
            );
            write_json(
                &mut socket,
                json!({ "method": "future/concurrent/event", "params": { "threadId": "thread-1" } }),
            );
            write_json(
                &mut socket,
                json!({ "id": requests["thread/read"].clone(), "result": { "kind": "read" } }),
            );
        });

        let mut options = AppServerClientOptions::new(AppServerEndpoint::UnixSocket {
            socket_path: socket_path.clone(),
        });
        options.request_timeout = Duration::from_secs(2);
        let client = AppServerClient::connect(options).expect("connect client");
        let read_handle = client.handle();
        let settings_handle = client.handle();
        let read_thread = thread::spawn(move || {
            read_handle.request("thread/read", json!({ "threadId": "thread-1" }))
        });
        let settings_thread = thread::spawn(move || {
            settings_handle.request(
                "thread/settings/update",
                json!({ "threadId": "thread-1", "effort": "low" }),
            )
        });
        assert_eq!(
            read_thread
                .join()
                .expect("read request thread")
                .expect("read response")["kind"],
            "read"
        );
        assert_eq!(
            settings_thread
                .join()
                .expect("settings request thread")
                .expect("settings response")["kind"],
            "settings"
        );
        let event = client
            .recv_event_timeout(Duration::from_secs(2))
            .expect("event receive")
            .expect("notification");
        assert!(matches!(
            event,
            AppServerEvent::Notification(RpcNotification { method, .. })
                if method == "future/concurrent/event"
        ));

        server.join().expect("server thread");
        drop(client);
        let _ = fs::remove_file(socket_path);
        fs::remove_dir(directory).expect("remove test directory");
    }

    #[cfg(unix)]
    #[test]
    fn actor_preserves_native_ids_raw_responses_and_pending_id_uniqueness() {
        use std::fs;
        use std::os::unix::net::UnixListener;

        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let (duplicate_seen_tx, duplicate_seen_rx) = mpsc::sync_channel(1);
        let (release_duplicate_tx, release_duplicate_rx) = mpsc::sync_channel(1);
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept client");
            let mut socket = tungstenite::accept(stream).expect("accept websocket");
            initialize_test_connection(&mut socket);

            let string_id = read_json(&mut socket);
            assert_eq!(string_id["id"], "backend-native-1");
            assert_eq!(string_id["futureRequestField"], json!({ "kept": true }));
            write_json(
                &mut socket,
                json!({
                    "id": "backend-native-1",
                    "result": { "thread": { "id": "thread-1" } },
                    "trace": { "future": true }
                }),
            );

            let signed_id = read_json(&mut socket);
            assert_eq!(signed_id["id"], i64::MIN);
            write_json(
                &mut socket,
                json!({
                    "id": i64::MIN,
                    "error": {
                        "code": -32001,
                        "message": "native request failed",
                        "data": { "retryAfterMs": 250 }
                    },
                    "futureTopLevel": [1, 2, 3]
                }),
            );

            let duplicate = read_json(&mut socket);
            assert_eq!(duplicate["id"], "duplicate-id");
            duplicate_seen_tx
                .send(())
                .expect("signal duplicate request");
            release_duplicate_rx
                .recv()
                .expect("release duplicate request");
            write_json(
                &mut socket,
                json!({ "id": "duplicate-id", "result": { "accepted": true } }),
            );
        });

        let mut options = AppServerClientOptions::new(AppServerEndpoint::UnixSocket {
            socket_path: socket_path.clone(),
        });
        options.request_timeout = Duration::from_secs(2);
        let client = AppServerClient::connect(options).expect("connect client");
        let handle = client.handle();

        let success = handle
            .request_raw_message(json!({
                "id": "backend-native-1",
                "method": "thread/read",
                "params": { "threadId": "thread-1" },
                "futureRequestField": { "kept": true }
            }))
            .expect("raw success response");
        assert_eq!(success["id"], "backend-native-1");
        assert_eq!(success["trace"]["future"], true);

        let error = handle
            .request_raw(
                json!(i64::MIN),
                "thread/read",
                json!({ "threadId": "thread-1" }),
            )
            .expect("raw error response");
        assert_eq!(error["id"], i64::MIN);
        assert_eq!(error["error"]["code"], -32001);
        assert_eq!(error["futureTopLevel"], json!([1, 2, 3]));

        let first_handle = handle.clone();
        let first = thread::spawn(move || {
            first_handle.request_raw(
                json!("duplicate-id"),
                "thread/read",
                json!({ "threadId": "thread-1" }),
            )
        });
        duplicate_seen_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("server observed first duplicate id");
        let duplicate_error = handle
            .request_raw(
                json!("duplicate-id"),
                "thread/read",
                json!({ "threadId": "thread-2" }),
            )
            .expect_err("second pending request id must be rejected");
        assert!(matches!(
            duplicate_error,
            AppServerClientError::RequestIdInUse(message)
                if message.contains("duplicate-id")
        ));
        release_duplicate_tx
            .send(())
            .expect("release first request");
        assert_eq!(
            first
                .join()
                .expect("first request thread")
                .expect("first request response")["result"]["accepted"],
            true
        );

        server.join().expect("server thread");
        drop(client);
        let _ = fs::remove_file(socket_path);
        fs::remove_dir(directory).expect("remove test directory");
    }

    #[cfg(unix)]
    #[test]
    fn actor_applies_backpressure_without_disconnecting_on_event_burst() {
        use std::fs;
        use std::os::unix::net::UnixListener;

        const EVENT_COUNT: usize = 16;

        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept client");
            let mut socket = tungstenite::accept(stream).expect("accept websocket");
            initialize_test_connection(&mut socket);
            for index in 0..EVENT_COUNT {
                write_json(
                    &mut socket,
                    json!({
                        "method": "item/commandExecution/outputDelta",
                        "params": { "threadId": "thread-1", "index": index }
                    }),
                );
            }
            let request = read_json(&mut socket);
            assert_eq!(request["method"], "thread/read");
            write_json(
                &mut socket,
                json!({ "id": request["id"].clone(), "result": { "thread": { "id": "thread-1" } } }),
            );
        });

        let mut options = AppServerClientOptions::new(AppServerEndpoint::UnixSocket {
            socket_path: socket_path.clone(),
        });
        options.event_capacity = 1;
        options.request_timeout = Duration::from_secs(2);
        let client = AppServerClient::connect(options).expect("connect client");

        thread::sleep(Duration::from_millis(100));
        for expected_index in 0..EVENT_COUNT {
            let event = client
                .recv_event_timeout(Duration::from_secs(2))
                .expect("event receive")
                .expect("notification");
            let AppServerEvent::Notification(notification) = event else {
                panic!("expected notification");
            };
            assert_eq!(notification.method, "item/commandExecution/outputDelta");
            assert_eq!(
                notification
                    .params
                    .as_ref()
                    .and_then(|params| params["index"].as_u64()),
                Some(expected_index as u64)
            );
        }
        let response = client
            .handle()
            .request("thread/read", json!({ "threadId": "thread-1" }))
            .expect("request after event burst");
        assert_eq!(response["thread"]["id"], "thread-1");

        server.join().expect("server thread");
        drop(client);
        let _ = fs::remove_file(socket_path);
        fs::remove_dir(directory).expect("remove test directory");
    }

    #[cfg(unix)]
    #[test]
    fn actor_times_out_pending_request_deterministically() {
        use std::fs;
        use std::os::unix::net::UnixListener;

        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept client");
            let mut socket = tungstenite::accept(stream).expect("accept websocket");
            initialize_test_connection(&mut socket);
            assert_eq!(read_json(&mut socket)["method"], "thread/read");
            thread::sleep(Duration::from_millis(300));
        });

        let mut options = AppServerClientOptions::new(AppServerEndpoint::UnixSocket {
            socket_path: socket_path.clone(),
        });
        options.request_timeout = Duration::from_millis(100);
        let client = AppServerClient::connect(options).expect("connect client");
        let error = client
            .handle()
            .request("thread/read", json!({ "threadId": "thread-1" }))
            .expect_err("request should time out");
        assert_eq!(
            error,
            AppServerClientError::Timeout {
                method: "thread/read".to_string()
            }
        );

        drop(client);
        server.join().expect("server thread");
        let _ = fs::remove_file(socket_path);
        fs::remove_dir(directory).expect("remove test directory");
    }

    #[cfg(unix)]
    fn initialize_test_connection(socket: &mut WebSocket<UnixStream>) {
        let initialize = read_json(socket);
        assert_eq!(initialize["method"], "initialize");
        write_json(
            socket,
            json!({ "id": initialize["id"].clone(), "result": { "userAgent": "test" } }),
        );
        assert_eq!(read_json(socket)["method"], "initialized");
    }

    #[cfg(unix)]
    fn read_json(socket: &mut WebSocket<UnixStream>) -> Value {
        loop {
            match socket.read().expect("read websocket") {
                Message::Text(text) => {
                    return serde_json::from_str(text.as_ref()).expect("parse websocket JSON");
                }
                Message::Ping(payload) => socket
                    .send(Message::Pong(payload))
                    .expect("send websocket pong"),
                message => panic!("unexpected websocket message: {message:?}"),
            }
        }
    }

    #[cfg(unix)]
    fn write_json(socket: &mut WebSocket<UnixStream>, value: Value) {
        socket
            .send(Message::Text(
                serde_json::to_string(&value)
                    .expect("serialize websocket JSON")
                    .into(),
            ))
            .expect("write websocket");
    }

    /// r355 D: an idle connection sleeps until the runtime writes or a caller
    /// sends; an inbound frame is handled at once, not at the next poll tick.
    #[cfg(unix)]
    #[test]
    fn idle_actor_waits_on_readiness_and_handles_frames_immediately() {
        use std::fs;
        use std::os::unix::net::UnixListener;

        let directory = short_socket_test_directory();
        let socket_path = directory.join("app-server.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind test socket");
        let (sent_tx, sent_rx) = mpsc::channel::<Instant>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept client");
            let mut socket = tungstenite::accept(stream).expect("accept websocket");
            initialize_test_connection(&mut socket);
            // Requests while idle are answered; the client sees each reply.
            for _ in 0..3 {
                let request = read_json(&mut socket);
                write_json(&mut socket, json!({"id": request["id"].clone(), "result": {"ok": true}}));
            }
            for n in 0..11 {
                go_rx.recv().expect("next notification");
                sent_tx.send(Instant::now()).expect("send time");
                write_json(&mut socket, json!({"method": "test/notice", "params": {"n": n}}));
            }
            go_rx.recv().ok();
        });
        let counter = Arc::new(AtomicU64::new(0));
        TEST_IDLE_WAKES.with(|probe| *probe.borrow_mut() = Some(counter.clone()));
        let client = AppServerClient::connect(AppServerClientOptions::new(AppServerEndpoint::UnixSocket {
            socket_path: socket_path.clone(),
        }))
        .expect("connect client");
        // Idle: no frame, no command, no pending deadline.
        let before = counter.load(Ordering::Relaxed);
        thread::sleep(Duration::from_millis(1000));
        let idle = counter.load(Ordering::Relaxed) - before;
        assert!(idle <= 2, "an idle actor woke {idle} times in one second");
        // Requests sent while idle are written at once.
        for _ in 0..3 {
            let started = Instant::now();
            client.handle().request("test/echo", json!({})).expect("reply");
            assert!(started.elapsed() < Duration::from_millis(500));
        }
        // Inbound notifications on an idle connection are not held for a tick.
        let mut latencies = Vec::new();
        for _ in 0..11 {
            thread::sleep(Duration::from_millis(20));
            go_tx.send(()).expect("go");
            let sent = sent_rx.recv().expect("sent time");
            loop {
                match client.recv_event_timeout(Duration::from_secs(2)).expect("event stream") {
                    Some(AppServerEvent::Notification(note)) if note.method == "test/notice" => break,
                    Some(_) => continue,
                    None => panic!("notification not delivered"),
                }
            }
            latencies.push(sent.elapsed());
        }
        latencies.sort();
        assert!(latencies[5] < Duration::from_millis(10), "median inbound latency {:?}", latencies[5]);
        go_tx.send(()).ok();
        let closing = Instant::now();
        drop(client);
        assert!(closing.elapsed() < Duration::from_secs(1), "shutdown took {:?}", closing.elapsed());
        server.join().expect("server thread");
        let _ = fs::remove_file(socket_path);
        fs::remove_dir(directory).expect("remove test directory");
    }
}

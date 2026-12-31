//! Durable services registry.
//!
//! `<cutex home>/services/registry.json` holds the records and the registry
//! settings. Every mutation takes the `registry.lock` file lock (fs2), so the
//! Management daemon (desktop routes) and the Agent Bus (agent MCP tools) can
//! both write it; the supervisor notices changes through `revision`.
//! Runtime facts (health, last seen, pid) live in `state.json`, written only by
//! the daemon's supervisor.

use crate::platform::lock_accounting::checked_operation;
use super::change_notice::{self, Action as NoticeAction, Actor as NoticeActor};
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::fs::OpenOptions;
use std::net::Ipv4Addr;
use std::net::SocketAddr;
use std::net::{TcpListener, TcpStream};
use std::time::Duration;
use std::path::Path;
use std::path::PathBuf;

use anyhow::Context;
use fs2::FileExt;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
use serde_json::Value;

use super::health::RuntimeSnapshot;
use super::health::ServiceHealth;

fn is_false(value: &bool) -> bool {
    !*value
}

fn changed_content_by_nonregistrant(before: &ServiceRecord, after: &ServiceRecord, caller: &Caller) -> bool {
    let registrant = matches!(caller, Caller::Agent { cutex_session_id, .. }
        if before.owner_cutex_session_id.as_ref() == Some(cutex_session_id));
    !registrant && execution_source_changed(before, after)
}

fn execution_source_changed(before: &ServiceRecord, after: &ServiceRecord) -> bool {
    before.runtime != after.runtime || before.host != after.host || before.port != after.port
        || before.path != after.path || before.root != after.root || before.command != after.command
        || before.cwd != after.cwd || before.env != after.env
        || before.proxy_host_header != after.proxy_host_header
        || before.login_link_command != after.login_link_command
}

pub const REGISTRY_FILE: &str = "registry.json";
pub const STATE_FILE: &str = "state.json";
pub const DEFAULT_PORT_RANGE_START: u16 = 24400;
pub const DEFAULT_PORT_RANGE_END: u16 = 24999;
pub const MAX_SERVICES: usize = 256;
const MAX_ENV_ENTRIES: usize = 64;
const MAX_COMMAND_CHARS: usize = 8192;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ServiceRuntime {
    /// Registered only; cutex just probes it.
    External,
    /// cutex runs the command, restarts it with backoff and keeps logs.
    /// `open` starts a stopped one.
    Managed,
    /// A supervised process without a web endpoint; readiness is process liveness.
    Worker,
    Static,
    /// An owner application integration which publishes notices without a proxy or child process.
    Integration,
}

impl ServiceRuntime {
    pub fn label(self) -> &'static str {
        match self {
            Self::External => "external",
            Self::Managed => "managed",
            Self::Worker => "worker",
            Self::Static => "static",
            Self::Integration => "integration",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "external" => Some(Self::External),
            "managed" => Some(Self::Managed),
            "worker" => Some(Self::Worker),
            "static" => Some(Self::Static),
            "integration" => Some(Self::Integration),
            _ => None,
        }
    }

    pub fn supervised(self) -> bool {
        matches!(self, Self::Managed | Self::Worker)
    }

    pub fn has_view(self) -> bool {
        !matches!(self, Self::Worker | Self::Integration)
    }
}

/// A shell command line (run by `cmd /C` / `sh -c`) or an argv array.
/// `{port}` in either form is replaced by the service port; `PORT` is also set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ServiceCommand {
    Shell(String),
    Argv(Vec<String>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceRecord {
    /// Owner grants access through the external client-certificate gateway.
    /// Omitted while false; older records and older-daemon rewrites fail closed.
    #[serde(default, skip_serializing_if = "is_false")]
    pub remote_access: bool,
    #[serde(default = "default_proxy_host_header")]
    pub proxy_host_header: String,
    pub slug: String,
    pub display_name: String,
    pub host: String,
    pub port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_cutex_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    /// Who manages it (capability `services-project-scope`): `session`
    /// (default; also every record written before the field existed) or
    /// `project`. Not written while `session`, so such records stay
    /// byte-identical for older daemons.
    #[serde(default, skip_serializing_if = "ServiceOwnerScope::is_session")]
    pub owner_scope: ServiceOwnerScope,
    pub runtime: ServiceRuntime,
    #[serde(default)]
    pub lifetime: ServiceLifetime,
    /// Persistent-service purpose. Kept as a string so future host values do
    /// not break older clients; this host currently accepts foreground/background.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
    /// An owner edit wins over an agent's later re-register hint.
    #[serde(default)]
    pub purpose_owner_set: bool,
    /// Per-service idle TTL override. `None` follows the host default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_ttl_minutes: Option<u32>,
    /// Owner-only: suppresses idle and absolute TTL reclaim, but not owner
    /// archive reclaim. This is deliberately distinct from `persistent`.
    #[serde(default)]
    pub pinned: bool,
    /// Owner-only organisation. These fields survive an owning agent
    /// re-registering the same slug.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_name: Option<String>,
    #[serde(default)]
    pub starred: bool,
    #[serde(default)]
    pub sort_order: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default)]
    pub hidden: bool,
    #[serde(default)]
    pub archived: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_at: Option<String>,
    /// Lifecycle anchor reset when an archived ephemeral service is restored,
    /// so time spent archived does not make it disappear immediately.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_started_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<ServiceCommand>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// Managed, owner only: a command (run like `command`, same cwd / env) that prints a
    /// one-time login URL of the running service (e.g. `claude-science url`). A view ticket
    /// for the service runs it and sends the browser to that URL's path and query.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login_link_command: Option<ServiceCommand>,
    /// Managed only: the owner stopped it, so the supervisor leaves it down
    /// (also across daemon restarts) until it is started again.
    #[serde(default)]
    pub stopped: bool,
    /// Absent on older registrations: preserve their forever-running behavior.
    #[serde(default)]
    pub idle_stop_preset: super::idle::IdleStopPreset,
    #[serde(default, skip_serializing_if = "is_false")]
    pub idle_policy_migrated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_idle_at: Option<String>,
    /// A failed on-demand attempt needs an explicit start/restart before retrying.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_wake_failed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_wake_failure_code: Option<String>,
    /// Managed only: the owning agent's latest `service_restart` request.
    /// A change seen by the supervisor restarts the running process once
    /// (not part of the launch fingerprint; ignored on daemon start).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_requested_at: Option<String>,
    /// The port came from the allocator (informational).
    #[serde(default)]
    pub port_allocated: bool,
    /// Managed only: the execution ceiling. cutex runs managed commands
    /// unsandboxed, so it is `unrestricted` (as the owner) until a sandboxed
    /// service runner exists (asks design §4.4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ceiling: Option<String>,
    /// Who registered it, and the ask (委托) whose turn it was registered in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<ServiceProvenance>,
    /// Home page tile: a static template (already validated, see
    /// [`super::tile::validate_tile`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tile: Option<Value>,
    /// Home page tile: a path inside the service the daemon fetches the
    /// template from (unset: `/.well-known/cutex-tile.json` unless `tile` is set).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tile_path: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    /// Binds a notification credential to this registration's execution source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notification_instance: Option<String>,
}

/// Who may manage a service (update / restart / unregister / re-register the
/// slug) besides the owner (capability `services-project-scope`).
///
/// - `session`: only the registering session (`ownerCutexSessionId`).
/// - `project`: the current Director of `projectId` (resolved live on every
///   call, never stored) and the registrant while it is still in that
///   project. A project service always carries a `projectId`.
///
/// Approvals still follow the caller's own permission envelope. An unknown
/// stored value reads as `session` (never widens who may manage it).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ServiceOwnerScope {
    #[default]
    Session,
    Project,
}
impl ServiceOwnerScope {
    pub fn parse(value: &str) -> ServicesResult<Self> {
        match value {
            "session" => Ok(Self::Session),
            "project" => Ok(Self::Project),
            _ => Err(ServicesError::bad_request(
                "ownerScope must be session or project",
            )),
        }
    }
    pub fn label(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Project => "project",
        }
    }
    pub fn is_session(&self) -> bool {
        *self == Self::Session
    }
}
impl<'de> Deserialize<'de> for ServiceOwnerScope {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Fail safe for values a newer daemon may add: no wider management.
        Ok(match Option::<String>::deserialize(deserializer)?.as_deref() {
            Some("project") => Self::Project,
            _ => Self::Session,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ServiceLifetime {
    Ephemeral,
    #[default]
    Persistent,
}
impl ServiceLifetime {
    pub fn parse(value: &str) -> ServicesResult<Self> {
        match value {
            "ephemeral" => Ok(Self::Ephemeral),
            "persistent" => Ok(Self::Persistent),
            _ => Err(ServicesError::bad_request(
                "lifetime must be ephemeral or persistent",
            )),
        }
    }
}

/// Owner setting `agentPersistentApproval`: whether an agent's request for a
/// persistent lifetime raises a `service_lifetime` approval (`ask`, default)
/// or is granted mechanically (`off`). The managed-execution gate is separate
/// and unaffected.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AgentPersistentApproval {
    #[default]
    Ask,
    Off,
}
impl AgentPersistentApproval {
    pub fn parse(value: &str) -> ServicesResult<Self> {
        match value {
            "ask" => Ok(Self::Ask),
            "off" => Ok(Self::Off),
            _ => Err(ServicesError::bad_request(
                "agentPersistentApproval must be ask or off",
            )),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceTombstone {
    pub slug: String,
    pub display_name: String,
    pub owner_cutex_session_id: Option<String>,
    pub lifetime: ServiceLifetime,
    pub reason: String,
    pub reclaimed_at: String,
}

/// Registration provenance of a service (asks design §4.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceProvenance {
    /// `owner` or the registering agent's durable session.
    pub registrant: String,
    /// The ask (委托) the registrant's turn was handling, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ask_id: Option<String>,
}

/// The ceiling of a runtime: managed commands run unrestricted.
pub fn ceiling_for(runtime: ServiceRuntime) -> Option<String> {
    runtime.supervised().then(|| "unrestricted".to_string())
}

fn provenance_for(caller: &Caller) -> ServiceProvenance {
    match caller {
        Caller::Owner => ServiceProvenance {
            registrant: "owner".into(),
            ask_id: None,
        },
        Caller::Agent {
            cutex_session_id, ..
        } => ServiceProvenance {
            registrant: cutex_session_id.clone(),
            ask_id: crate::asks::store::AskStore::open_default()
                .ok()
                .and_then(|store| store.peek().ok().flatten())
                .and_then(|state| match &state.leases.get(cutex_session_id)?.holder {
                    crate::asks::model::LeaseHolder::Ask { ask_id, .. } => Some(ask_id.clone()),
                    _ => None,
                }),
        },
    }
}

impl ServiceRecord {
    pub fn require_view(&self) -> ServicesResult<()> {
        if !self.runtime.has_view() {
            return Err(ServicesError::new(409, "service_has_no_view", "This service has no proxied web view."));
        }
        Ok(())
    }

    /// What a supervised process depends on; a change restarts it.
    pub fn launch_fingerprint(&self) -> String {
        serde_json::to_string(&json!([self.command, self.cwd, self.env, self.port]))
            .unwrap_or_default()
    }

    pub fn url_for_host(&self, host: &str) -> String {
        format!(
            "http://{}:{}{}",
            host,
            self.port,
            self.path.as_deref().unwrap_or("/")
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ServicesSettings {
    pub agent_external_default_lifetime: ServiceLifetime,
    pub agent_persistent_approval: AgentPersistentApproval,
    #[serde(default = "default_proxy_max_connections")]
    pub proxy_max_connections: u16,
    pub port_range_start: u16,
    pub port_range_end: u16,
    pub ephemeral_idle_minutes: u32,
    pub ephemeral_ttl_hours: u32,
    pub reclaim_on_owner_archive: bool,
    pub tombstone_days: u32,
    pub ephemeral_max_restarts: u32,
}

impl Default for ServicesSettings {
    fn default() -> Self {
        Self {
            agent_external_default_lifetime: ServiceLifetime::Ephemeral,
            agent_persistent_approval: AgentPersistentApproval::Ask,
            port_range_start: DEFAULT_PORT_RANGE_START,
            port_range_end: DEFAULT_PORT_RANGE_END,
            proxy_max_connections: default_proxy_max_connections(),
            ephemeral_idle_minutes: 30,
            ephemeral_ttl_hours: 24,
            reclaim_on_owner_archive: true,
            tombstone_days: 7,
            ephemeral_max_restarts: 2,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Registry {
    #[serde(default)]
    pub schema_version: u32,
    #[serde(default)]
    pub revision: u64,
    #[serde(default)]
    pub settings: ServicesSettings,
    #[serde(default)]
    pub services: BTreeMap<String, ServiceRecord>,
    #[serde(default)]
    pub tombstones: BTreeMap<String, ServiceTombstone>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_service_notices: Vec<change_notice::Notice>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServicesError {
    pub status: u16,
    pub code: &'static str,
    pub message: String,
}

impl ServicesError {
    pub fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(400, "invalid_request", message)
    }

    pub fn not_found(slug: &str) -> Self {
        Self::new(
            404,
            "service_not_found",
            format!("no service `{slug}` on this host"),
        )
    }

    pub fn unavailable(error: impl std::fmt::Display) -> Self {
        Self::new(503, "services_store_unavailable", error.to_string())
    }
}

impl std::fmt::Display for ServicesError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ServicesError {}

pub type ServicesResult<T> = Result<T, ServicesError>;

/// Who is mutating the registry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Caller {
    /// Management root credential (the desktop): any record, any field.
    Owner,
    /// An agent through MCP: owns what it registers, touches only its own.
    Agent {
        cutex_session_id: String,
        project_id: Option<String>,
    },
}

/// `POST /v2/services` and `service_register`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RegisterRequest {
    #[serde(default)]
    pub idle_stop_preset: Option<String>,
    #[serde(default)]
    pub proxy_host_header: Option<String>,
    pub slug: String,
    #[serde(default)]
    pub reveal: bool,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub runtime: Option<String>,
    #[serde(default)]
    pub lifetime: Option<String>,
    /// Hint for a persistent service: foreground or background.
    #[serde(default)]
    pub purpose: Option<String>,
    /// Optional idle TTL for an ephemeral service. Agents may request one up
    /// to the host's configured ephemeral maximum.
    #[serde(default)]
    pub idle_ttl_minutes: Option<u32>,
    /// Owner only. Agents cannot make an ephemeral service indefinite.
    #[serde(default)]
    pub pinned: Option<bool>,
    #[serde(default)]
    pub root: Option<String>,
    #[serde(default)]
    pub command: Option<ServiceCommand>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub env: Option<BTreeMap<String, String>>,
    /// Owner only, managed only (see `ServiceRecord::login_link_command`).
    #[serde(default)]
    pub login_link_command: Option<ServiceCommand>,
    /// Owner only (agents get their own session/project).
    #[serde(default)]
    pub owner_cutex_session_id: Option<String>,
    #[serde(default)]
    pub project_id: Option<String>,
    /// `session` or `project` (see [`ServiceOwnerScope`]). Agents: `project`
    /// needs a current project; omitted keeps an existing record's scope
    /// (new records: `session`; the agent API defaults a sole-project
    /// Director to `project`). Owner: `project` needs `projectId`.
    #[serde(default)]
    pub owner_scope: Option<String>,
    /// Static home page tile template (capability `service-tiles`).
    #[serde(default)]
    pub tile: Option<Value>,
    /// Path inside the service serving the tile template.
    #[serde(default)]
    pub tile_path: Option<String>,
    /// Set by the agent API after the owner approved a static root outside
    /// the caller's cwd / project workspace; never part of the wire format.
    #[serde(skip)]
    pub static_root_approved: bool,
}

/// Distinguishes an absent field from an explicit `null`.
fn nullable<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

/// `PATCH /v2/services/{slug}` and `service_update`. `null` clears
/// optional fields; `env` merges (`"KEY": null` removes a key).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ServiceRegistration {
    pub created_at: String,
    pub owner_cutex_session_id: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpdateRequest {
    #[serde(default)]
    pub reason: Option<String>,
    /// Optional owner-side compare-and-set for a grant/migration or stale UI.
    #[serde(default)]
    pub if_registration: Option<ServiceRegistration>,
    /// Owner Management PATCH only; never an agent-controlled setting.
    #[serde(default)]
    pub remote_access: Option<bool>,
    #[serde(default)]
    pub idle_stop_preset: Option<String>,
    #[serde(default)]
    pub proxy_host_header: Option<String>,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default, deserialize_with = "nullable")]
    pub path: Option<Option<String>>,
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default)]
    pub runtime: Option<String>,
    #[serde(default)]
    pub lifetime: Option<String>,
    /// Owner-only; `null` leaves a persistent service uncategorised.
    #[serde(default, deserialize_with = "nullable")]
    pub purpose: Option<Option<String>>,
    /// `null` restores the host default.
    #[serde(default, deserialize_with = "nullable")]
    pub idle_ttl_minutes: Option<Option<u32>>,
    /// Owner only.
    #[serde(default)]
    pub pinned: Option<bool>,
    #[serde(default, deserialize_with = "nullable")]
    pub group_name: Option<Option<String>>,
    #[serde(default)]
    pub starred: Option<bool>,
    #[serde(default)]
    pub sort_order: Option<i32>,
    #[serde(default, deserialize_with = "nullable")]
    pub note: Option<Option<String>>,
    #[serde(default)]
    pub hidden: Option<bool>,
    #[serde(default)]
    pub archived: Option<bool>,
    #[serde(default)]
    pub root: Option<String>,
    #[serde(default, deserialize_with = "nullable")]
    pub command: Option<Option<ServiceCommand>>,
    #[serde(default, deserialize_with = "nullable")]
    pub cwd: Option<Option<String>>,
    #[serde(default)]
    pub env: Option<BTreeMap<String, Option<String>>>,
    /// Owner only; `null` clears it.
    #[serde(default, deserialize_with = "nullable")]
    pub login_link_command: Option<Option<ServiceCommand>>,
    /// Owner only.
    #[serde(default, deserialize_with = "nullable")]
    pub owner_cutex_session_id: Option<Option<String>>,
    #[serde(default, deserialize_with = "nullable")]
    pub project_id: Option<Option<String>>,
    /// `session` | `project`. Agents may only turn a service they manage
    /// into a project service (of their current project); turning a project
    /// service back into a session service is owner only.
    #[serde(default)]
    pub owner_scope: Option<String>,
    /// `null` clears the static tile.
    #[serde(default, deserialize_with = "nullable")]
    pub tile: Option<Option<Value>>,
    /// `null` restores the default tile path.
    #[serde(default, deserialize_with = "nullable")]
    pub tile_path: Option<Option<String>>,
    /// See `RegisterRequest::static_root_approved`.
    #[serde(skip)]
    pub static_root_approved: bool,
}

/// What a validate-only pass found that still needs the owner.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MutationCheck {
    /// A static root outside the agent caller's cwd / project workspace that
    /// the stored record does not already use: needs the owner's approval.
    pub static_root_approval: Option<super::static_files::CheckedRoot>,
}

/// Root approval need for `checked` given the root already stored.
fn root_review(
    checked: Option<&super::static_files::CheckedRoot>,
    stored: Option<&str>,
) -> Option<super::static_files::CheckedRoot> {
    checked
        .filter(|root| root.needs_approval && stored != Some(root.path.as_str()))
        .cloned()
}

/// `PATCH /v2/services` body (registry settings).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SettingsPatch {
    pub agent_external_default_lifetime: Option<String>,
    pub agent_persistent_approval: Option<String>,
    #[serde(default)]
    pub proxy_max_connections: Option<u16>,
    #[serde(default)]
    pub port_range_start: Option<u16>,
    #[serde(default)]
    pub port_range_end: Option<u16>,
    pub ephemeral_idle_minutes: Option<u32>,
    pub ephemeral_ttl_hours: Option<u32>,
    pub reclaim_on_owner_archive: Option<bool>,
    pub tombstone_days: Option<u32>,
    pub ephemeral_max_restarts: Option<u32>,
}

pub fn now_rfc3339() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn default_proxy_host_header() -> String {
    "preserve".into()
}
fn default_proxy_max_connections() -> u16 {
    192
}
fn validate_proxy_host_header(value: &str) -> ServicesResult<String> {
    match value {
        "preserve" | "upstream" => Ok(value.into()),
        _ => Err(ServicesError::bad_request(
            "proxyHostHeader must be preserve or upstream",
        )),
    }
}

pub fn validate_slug(slug: &str) -> ServicesResult<()> {
    let bytes = slug.as_bytes();
    let ok = !bytes.is_empty()
        && bytes.len() <= 63
        && bytes[0].is_ascii_alphanumeric()
        && bytes[bytes.len() - 1] != b'-'
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-');
    if ok {
        Ok(())
    } else {
        Err(ServicesError::new(
            400,
            "invalid_slug",
            "slug must be 1-63 chars of a-z, 0-9 and '-', starting with a letter or digit",
        ))
    }
}

fn validate_display_name(name: &str) -> ServicesResult<String> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > 120 || name.chars().any(char::is_control) {
        return Err(ServicesError::bad_request(
            "displayName must be 1-120 printable characters",
        ));
    }
    Ok(name.to_string())
}

fn validate_path(path: &str) -> ServicesResult<String> {
    let path = path.trim();
    if !path.starts_with('/')
        || path.len() > 512
        || path.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(ServicesError::bad_request(
            "path must start with '/' and contain no whitespace",
        ));
    }
    Ok(path.to_string())
}

fn validate_command(command: &ServiceCommand) -> ServicesResult<()> {
    let bad = match command {
        ServiceCommand::Shell(line) => {
            line.trim().is_empty() || line.len() > MAX_COMMAND_CHARS || line.contains('\0')
        }
        ServiceCommand::Argv(argv) => {
            argv.is_empty()
                || argv[0].trim().is_empty()
                || argv.len() > 256
                || argv.iter().map(String::len).sum::<usize>() > MAX_COMMAND_CHARS
                || argv.iter().any(|arg| arg.contains('\0'))
        }
    };
    if bad {
        return Err(ServicesError::bad_request(
            "command must be a non-empty command line or argv array",
        ));
    }
    Ok(())
}

/// A login-link command runs at view time without an approval card: owner only.
fn owner_only_login_link(caller: &Caller) -> ServicesResult<()> {
    match caller {
        Caller::Owner => Ok(()),
        Caller::Agent { .. } => Err(ServicesError::new(
            403,
            "owner_only",
            "loginLinkCommand can only be set by the owner",
        )),
    }
}

fn validate_cwd(cwd: &str) -> ServicesResult<String> {
    let cwd = cwd.trim();
    let path = Path::new(cwd);
    if cwd.is_empty() || !path.is_absolute() {
        return Err(ServicesError::bad_request("cwd must be an absolute path"));
    }
    if !path.is_dir() {
        return Err(ServicesError::new(
            400,
            "cwd_not_found",
            format!("cwd `{cwd}` is not a directory on this host"),
        ));
    }
    Ok(cwd.to_string())
}

fn validate_env_entry(key: &str, value: Option<&str>) -> ServicesResult<()> {
    if key.is_empty()
        || key.len() > 128
        || key.contains(['=', '\0'])
        || key.chars().any(char::is_whitespace)
        || value.is_some_and(|value| value.contains('\0') || value.len() > 8192)
    {
        return Err(ServicesError::bad_request(format!(
            "invalid env entry `{key}`"
        )));
    }
    Ok(())
}

fn validate_session_id(id: &str) -> ServicesResult<String> {
    crate::role_revision::CutexSessionId::new(id.to_string())
        .map(|_| id.to_string())
        .map_err(|_| ServicesError::bad_request("invalid ownerCutexSessionId"))
}

fn validate_project_id(id: &str) -> ServicesResult<String> {
    crate::agent_management::ProjectId::new(id.to_string())
        .map(|_| id.to_string())
        .map_err(|_| ServicesError::bad_request("invalid projectId"))
}

/// Supervised runtimes need a command; external ones must not have one.
fn validate_runtime_fields(record: &ServiceRecord) -> ServicesResult<()> {
    if !record.runtime.has_view()
        && (record.port != 0 || record.path.is_some() || record.root.is_some()
            || record.tile_path.is_some() || record.login_link_command.is_some())
    {
        return Err(ServicesError::bad_request("portless services forbid port, path, root, tilePath and loginLinkCommand"));
    }
    if record.runtime == ServiceRuntime::Integration
        && (record.owner_cutex_session_id.is_some() || record.project_id.is_some() || record.remote_access)
    {
        return Err(ServicesError::bad_request("integrations are owned locally by the desktop owner"));
    }
    if record.runtime == ServiceRuntime::Static {
        if record.root.is_none()
            || record.port != 0
            || record.command.is_some()
            || record.cwd.is_some()
            || !record.env.is_empty()
        {
            return Err(ServicesError::bad_request(
                "static requires root and forbids port, command, cwd and env",
            ));
        }
    } else if record.root.is_some() {
        return Err(ServicesError::bad_request(
            "root is only for static services",
        ));
    }
    if record.login_link_command.is_some() && record.runtime != ServiceRuntime::Managed {
        return Err(ServicesError::bad_request(
            "loginLinkCommand is only for managed services",
        ));
    }
    if record.runtime.supervised() {
        if record.command.is_none() {
            return Err(ServicesError::bad_request(format!(
                "a {} service needs a command",
                record.runtime.label()
            )));
        }
    } else if record.command.is_some() || record.cwd.is_some() || !record.env.is_empty() {
        return Err(ServicesError::bad_request(
            "command, cwd and env are only for managed services",
        ));
    }
    Ok(())
}

/// The lowest port in the configured range that no record on this host uses
/// and that `is_free` (the OS check) accepts.
pub fn allocate_port(
    settings: &ServicesSettings,
    used: &HashSet<u16>,
    is_free: impl Fn(u16) -> bool,
) -> Option<u16> {
    (settings.port_range_start..=settings.port_range_end)
        .filter(|port| *port != 0 && !used.contains(port))
        .find(|port| !super::control_ports::forbidden(*port) && is_free(*port))
}

/// A loopback port must reject a connect and allow a bind.
pub fn os_port_free(port: u16) -> bool {
    let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    if checked_operation!(Http, TcpStream::connect_timeout(&loopback, Duration::from_millis(50))).is_ok() {
        return false;
    }
    loopback_bindable(port)
}

fn loopback_bindable(port: u16) -> bool {
    TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok()
}

/// Whether `caller` may manage `record` (update / restart / unregister /
/// re-register its slug; see [`ServiceOwnerScope`]). Resolves the project's
/// Director on every call: a Director replaced a moment ago no longer
/// manages, its successor does. An agent's project is the one resolved for
/// this request (`Caller::Agent::project_id`).
pub fn may_manage(record: &ServiceRecord, caller: &Caller) -> bool {
    ManagementAccess::read(caller).permits(record, caller)
}

pub(super) struct ManagementAccess {
    directors: std::sync::Arc<BTreeMap<String, (String, u64)>>,
    pa_projects: std::collections::BTreeSet<String>,
}
impl ManagementAccess {
    fn read(caller: &Caller) -> Self {
        Self::for_list(match caller {
            Caller::Agent { cutex_session_id, .. } => super::authority::pa_projects(cutex_session_id),
            Caller::Owner => Default::default(),
        })
    }

    pub(super) fn for_list(pa_projects: std::collections::BTreeSet<String>) -> Self {
        Self { directors: crate::director_address::project_directors().unwrap_or_default(), pa_projects }
    }

    pub(super) fn director(&self, record: &ServiceRecord) -> Option<&str> {
        self.directors.get(record.project_id.as_deref()?).map(|(id, _)| id.as_str())
    }

    pub(super) fn permits(&self, record: &ServiceRecord, caller: &Caller) -> bool {
        let Caller::Agent { cutex_session_id, project_id } = caller else {
            return true;
        };
        let registrant = record.owner_cutex_session_id.as_deref() == Some(cutex_session_id.as_str());
        let Some(project) = record.project_id.as_deref() else { return registrant; };
        (registrant && (record.owner_scope == ServiceOwnerScope::Session || project_id.as_deref() == Some(project)))
            || self.director(record) == Some(cutex_session_id.as_str())
            || self.pa_projects.contains(project)
    }
}

fn ensure_owns(record: &ServiceRecord, caller: &Caller, access: &ManagementAccess) -> ServicesResult<()> {
    if access.permits(record, caller) {
        return Ok(());
    }
    let message = if record.project_id.is_some() {
        format!(
            "service `{}` requires the owner, its eligible registrant, the current Director, or an authorized Personal Assistant",
            record.slug
        )
    } else {
        format!(
            "service `{}` belongs to another agent or the owner",
            record.slug
        )
    };
    Err(ServicesError::new(403, "not_service_owner", message))
}

fn project_scope_unavailable(message: &str) -> ServicesError {
    ServicesError::new(409, "project_scope_unavailable", message.to_string())
}

fn ensure_unchanged(
    actual: Option<&ServiceRecord>,
    expected: Option<Option<&ServiceRecord>>,
) -> ServicesResult<()> {
    if expected.is_some_and(|expected| actual != expected) {
        return Err(ServicesError::new(
            409,
            "service_changed",
            "service changed while confirmation was pending; inspect it and retry",
        ));
    }
    Ok(())
}

fn port_conflict(registry: &Registry, slug: &str, host: &str, port: u16) -> ServicesResult<()> {
    super::control_ports::check(port)?;
    if port == 0 {
        return Ok(());
    }
    if let Some(other) = registry
        .services
        .values()
        .find(|other| other.slug != slug && other.host == host && other.port == port)
    {
        return Err(ServicesError::new(
            409,
            "port_in_use",
            format!("port {port} is already registered to `{}`", other.slug),
        ));
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct ServiceStore {
    dir: PathBuf,
    host: String,
    port_probe: fn(u16) -> bool,
}

impl ServiceStore {
    pub fn new(dir: impl Into<PathBuf>, host: impl Into<String>) -> Self {
        Self {
            dir: dir.into(),
            host: host.into(),
            port_probe: os_port_free,
        }
    }

    /// `<cutex home>/services` for this host.
    pub fn open_default() -> anyhow::Result<Self> {
        Ok(Self::new(
            crate::config::paths::config_dir()?.join("services"),
            crate::platform::host::current_host_name(),
        ))
    }

    #[cfg(test)]
    pub fn with_port_probe(mut self, probe: fn(u16) -> bool) -> Self {
        self.port_probe = probe;
        self
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn registry_path(&self) -> PathBuf {
        self.dir.join(REGISTRY_FILE)
    }

    pub fn state_path(&self) -> PathBuf {
        self.dir.join(STATE_FILE)
    }

    pub fn logs_dir(&self) -> PathBuf {
        self.dir.join("logs")
    }

    pub fn log_path(&self, slug: &str) -> PathBuf {
        self.logs_dir().join(format!("{slug}.log"))
    }

    pub fn load(&self) -> ServicesResult<Registry> {
        read_registry(&self.registry_path()).map_err(ServicesError::unavailable)
    }

    /// New retention and owner-organisation intent that r257 would ignore
    /// and then discard on its next registry write.
    pub fn has_previous_build_rollback_blockers(&self) -> ServicesResult<bool> {
        let registry = self.load()?;
        Ok(registry.settings.ephemeral_idle_minutes == 0
            || registry.services.values().any(|record| {
                !record.runtime.has_view()
                    || record.purpose.is_some()
                    || record.purpose_owner_set
                    || record.idle_ttl_minutes.is_some()
                    || record.pinned
                    || record.group_name.is_some()
                    || record.starred
                    || record.sort_order != 0
                    || record.note.is_some()
                    || record.hidden
                    || record.archived
                    || record.archived_at.is_some()
                    || record.retention_started_at.is_some()
            }))
    }

    pub fn get(&self, slug: &str) -> ServicesResult<ServiceRecord> {
        let mut registry = self.load()?;
        registry.services.remove(slug).ok_or_else(|| {
            if let Some(tombstone) = registry.tombstones.get(slug) {
                ServicesError::new(
                    410,
                    "service_reclaimed",
                    format!(
                        "service was reclaimed: {} at {}",
                        tombstone.reason, tombstone.reclaimed_at
                    ),
                )
            } else {
                ServicesError::not_found(slug)
            }
        })
    }

    pub fn get_tombstone(&self, slug: &str) -> ServicesResult<Option<ServiceTombstone>> {
        Ok(self.load()?.tombstones.remove(slug))
    }

    /// Locked read-modify-write; bumps `revision` when anything changed.
    /// Run `f` on a copy of the registry and discard the result: the
    /// validate-only path (nothing is written, no lock file is created).
    fn dry_run<T>(&self, f: impl FnOnce(&mut Registry) -> ServicesResult<T>) -> ServicesResult<T> {
        let mut registry =
            read_registry(&self.registry_path()).map_err(ServicesError::unavailable)?;
        registry.schema_version = registry.schema_version.max(3);
        f(&mut registry)
    }

    pub fn mutate<T>(
        &self,
        f: impl FnOnce(&mut Registry) -> ServicesResult<T>,
    ) -> ServicesResult<T> {
        std::fs::create_dir_all(&self.dir).map_err(ServicesError::unavailable)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(self.dir.join("registry.lock"))
            .map_err(ServicesError::unavailable)?;
        lock.lock_exclusive().map_err(ServicesError::unavailable)?;
        let path = self.registry_path();
        let mut registry = read_registry(&path).map_err(ServicesError::unavailable)?;
        let before = registry.clone();
        if registry.schema_version < 1 {
            // Under the registry lock, preserve the exact old bytes once, before
            // writing any new-format record. A restart never replaces the backup.
            if path.exists() {
                let backup = self.dir.join("registry.json.pre-services-proxy");
                if !backup.exists() {
                    let bytes = std::fs::read(&path).map_err(ServicesError::unavailable)?;
                    crate::config::atomic::write_private_bytes_atomic(&backup, &bytes)
                        .map_err(ServicesError::unavailable)?;
                }
            }
        }
        registry.schema_version = registry.schema_version.max(3);
        let result = f(&mut registry)?;
        for (slug, record) in &mut registry.services {
            if let Some(previous) = before.services.get(slug) {
                if previous.notification_instance.is_some()
                    && (execution_source_changed(previous, record)
                        || previous.owner_cutex_session_id != record.owner_cutex_session_id
                        || previous.project_id != record.project_id
                        || previous.owner_scope != record.owner_scope
                        || (!previous.archived && record.archived))
                {
                    record.notification_instance = None;
                }
            }
        }
        if registry != before {
            registry.revision = before.revision + 1;
            crate::config::atomic::write_private_pretty_json_atomic(
                &path,
                &registry,
                "services registry",
            )
            .map_err(ServicesError::unavailable)?;
        }
        let _ = fs2::FileExt::unlock(&lock);
        Ok(result)
    }

    /// Register (or, for an agent re-registering its own slug, update) a
    /// service. Returns the record and whether it was newly created.
    pub fn register(
        &self,
        request: RegisterRequest,
        caller: &Caller,
    ) -> ServicesResult<(ServiceRecord, bool)> {
        let candidate = self.prepare_register_port(&request)?;
        self.register_inner(request, caller, true, None, candidate)
            .map(|(record, created, _)| (record, created))
    }

    pub fn register_if_unchanged(
        &self,
        request: RegisterRequest,
        caller: &Caller,
        expected: Option<&ServiceRecord>,
        candidate: Option<u16>,
    ) -> ServicesResult<(ServiceRecord, bool)> {
        self.register_inner(request, caller, true, Some(expected), candidate)
            .map(|(record, created, _)| (record, created))
    }

    /// Validate a register request exactly like `register` (slug, fields,
    /// ownership, port, root) without changing anything, so an invalid request
    /// never reaches an owner approval. Reports what still needs the owner.
    pub fn validate_register(
        &self,
        request: RegisterRequest,
        caller: &Caller,
    ) -> ServicesResult<MutationCheck> {
        let candidate = self.prepare_register_port(&request)?;
        self.register_inner(request, caller, false, None, candidate)
            .map(|(_, _, check)| check)
    }

    pub fn validate_register_if_unchanged(
        &self,
        request: RegisterRequest,
        caller: &Caller,
        expected: Option<&ServiceRecord>,
    ) -> ServicesResult<MutationCheck> {
        let candidate = self.prepare_register_port(&request)?;
        self.register_inner(request, caller, false, Some(expected), candidate)
            .map(|(_, _, check)| check)
    }

    /// Network probes precede both the roster and registry fences. Recheck
    /// the range, registry occupancy and loopback bind at commit.
    pub(super) fn prepare_register_port(&self, request: &RegisterRequest) -> ServicesResult<Option<u16>> {
        let runtime = request.runtime.as_deref().map_or(Some(ServiceRuntime::External), ServiceRuntime::parse);
        if request.port.is_some() || runtime.is_none_or(|runtime| !runtime.has_view() || runtime == ServiceRuntime::Static) {
            return Ok(None);
        }
        let registry = self.load()?;
        if registry.services.get(&request.slug).is_some_and(|record| record.port != 0) {
            return Ok(None);
        }
        let used = registry.services.values().filter(|record| record.host == self.host)
            .map(|record| record.port).collect();
        Ok(allocate_port(&registry.settings, &used, self.port_probe))
    }

    fn register_inner(
        &self,
        request: RegisterRequest,
        caller: &Caller,
        commit: bool,
        expected: Option<Option<&ServiceRecord>>,
        candidate: Option<u16>,
    ) -> ServicesResult<(ServiceRecord, bool, MutationCheck)> {
        validate_slug(&request.slug)?;
        let runtime = match request.runtime.as_deref() {
            None => ServiceRuntime::External,
            Some(value) => ServiceRuntime::parse(value).ok_or_else(|| {
                ServicesError::bad_request("runtime must be external, managed, worker, static or integration")
            })?,
        };
        if runtime == ServiceRuntime::Integration && !matches!(caller, Caller::Owner) {
            return Err(ServicesError::new(403, "owner_only", "only the owner can register an integration"));
        }
        if !runtime.has_view()
            && (request.port.is_some() || request.path.is_some() || request.root.is_some()
                || request.tile_path.is_some() || request.login_link_command.is_some() || request.reveal)
        {
            return Err(ServicesError::bad_request("portless services forbid port, path, root, tilePath, loginLinkCommand and reveal"));
        }
        if runtime == ServiceRuntime::Static
            && (request.port.is_some()
                || request.command.is_some()
                || request.env.is_some()
                || request.cwd.is_some())
        {
            return Err(ServicesError::bad_request(
                "static forbids port, command, cwd and env",
            ));
        }
        let checked_root = request
            .root
            .as_deref()
            .map(|root| super::static_files::check_root(root, &self.dir, caller))
            .transpose()?;
        let root = checked_root.as_ref().map(|root| root.path.clone());
        let requested_lifetime = request
            .lifetime
            .as_deref()
            .map(ServiceLifetime::parse)
            .transpose()?;
        if matches!(caller, Caller::Agent { .. }) && request.pinned.is_some() {
            return Err(ServicesError::bad_request("pinned is owner only"));
        }
        let display_name =
            validate_display_name(request.display_name.as_deref().unwrap_or(&request.slug))?;
        let path = request.path.as_deref().map(validate_path).transpose()?;
        let tile = request
            .tile
            .as_ref()
            .filter(|tile| !tile.is_null())
            .map(super::tile::validate_tile_request)
            .transpose()?;
        let tile_path = request
            .tile_path
            .as_deref()
            .map(super::tile::validate_tile_path_request)
            .transpose()?;
        let cwd = request.cwd.as_deref().map(validate_cwd).transpose()?;
        if let Some(command) = &request.command {
            validate_command(command)?;
        }
        if let Some(command) = &request.login_link_command {
            owner_only_login_link(caller)?;
            validate_command(command)?;
        }
        let env = request.env.clone().unwrap_or_default();
        if env.len() > MAX_ENV_ENTRIES {
            return Err(ServicesError::bad_request("too many env entries"));
        }
        for (key, value) in &env {
            validate_env_entry(key, Some(value))?;
        }
        if request.port == Some(0) {
            return Err(ServicesError::bad_request("port must be 1-65535"));
        }
        let requested_scope = request
            .owner_scope
            .as_deref()
            .map(ServiceOwnerScope::parse)
            .transpose()?;
        let (owner, project) = match caller {
            Caller::Owner => (
                request
                    .owner_cutex_session_id
                    .as_deref()
                    .map(validate_session_id)
                    .transpose()?,
                request
                    .project_id
                    .as_deref()
                    .map(validate_project_id)
                    .transpose()?,
            ),
            Caller::Agent {
                cutex_session_id,
                project_id,
            } => {
                if request.owner_cutex_session_id.is_some() || request.project_id.is_some() {
                    return Err(ServicesError::bad_request(
                        "owner and project come from the calling agent",
                    ));
                }
                (Some(cutex_session_id.clone()), project_id.clone())
            }
        };
        let host = self.host.clone();
        let verify_bind = std::ptr::fn_addr_eq(self.port_probe, os_port_free as fn(u16) -> bool);
        let access = ManagementAccess::read(caller);
        let actor = NoticeActor::for_caller(caller);
        let apply = |registry: &mut Registry| {
            let existing = registry.services.get(&request.slug).cloned();
            ensure_unchanged(existing.as_ref(), expected)?;
            if existing.as_ref().is_some_and(|before| (before.runtime == ServiceRuntime::Worker) != (runtime == ServiceRuntime::Worker)) {
                return Err(ServicesError::bad_request("worker runtime cannot be changed in place; unregister and register a new service"));
            }
            validate_idle_ttl(request.idle_ttl_minutes, &registry.settings)?;
            if let Some(existing) = &existing {
                match caller {
                    Caller::Agent { .. } => ensure_owns(existing, caller, &access).map_err(|_| {
                        ServicesError::new(
                            409,
                            "slug_taken",
                            format!(
                                "slug `{}` is registered by someone else; pick another slug",
                                request.slug
                            ),
                        )
                    })?,
                    Caller::Owner => {
                        return Err(ServicesError::new(
                            409,
                            "slug_taken",
                            format!("slug `{}` is already registered", request.slug),
                        ))
                    }
                }
            } else if registry.services.len() >= MAX_SERVICES {
                return Err(ServicesError::new(
                    409,
                    "too_many_services",
                    format!("at most {MAX_SERVICES} services per host"),
                ));
            }
            let (port, port_allocated) = if !runtime.has_view() || runtime == ServiceRuntime::Static {
                (0, false)
            } else {
                match (request.port, &existing) {
                    (Some(port), _) => (port, false),
                    (None, Some(existing)) if existing.port != 0 => {
                        (existing.port, existing.port_allocated)
                    }
                    (None, _) => {
                        let used: HashSet<u16> = registry
                            .services
                            .values()
                            .filter(|record| record.host == host)
                            .map(|record| record.port)
                            .collect();
                        let port =
                            allocate_port(&registry.settings, &used, |port| {
                                candidate == Some(port) && (!verify_bind || loopback_bindable(port))
                            }).ok_or_else(|| {
                                // Only the prepared port was rechecked. A failed
                                // recheck says nothing about the rest of the range.
                                if let Some(port) = candidate {
                                    let range = registry.settings.port_range_start..=registry.settings.port_range_end;
                                    if !range.contains(&port) || super::control_ports::forbidden(port) {
                                        return ServicesError::new(409, "service_changed",
                                            "The preselected port is now reserved or outside the configured range. Retry registration.");
                                    }
                                    return ServicesError::new(409, "port_in_use",
                                        format!("Preselected port {port} is no longer available. Retry registration."));
                                }
                                ServicesError::new(
                                    409,
                                    "no_free_port",
                                    format!(
                                        "no free port in {}-{}",
                                        registry.settings.port_range_start,
                                        registry.settings.port_range_end
                                    ),
                                )
                            })?;
                        (port, true)
                    }
                }
            };
            port_conflict(registry, &request.slug, &host, port)?;
            if let Some(record) = &existing {
                if matches!(caller, Caller::Agent { cutex_session_id, .. }
                    if record.owner_cutex_session_id.as_deref() != Some(cutex_session_id.as_str()))
                    && requested_scope.is_some_and(|scope| scope != record.owner_scope)
                {
                    return Err(project_scope_unavailable("re-registering another agent's service preserves its scope"));
                }
            }
            let owner_scope = match (requested_scope, &existing) {
                (Some(ServiceOwnerScope::Session), Some(existing))
                    if existing.owner_scope == ServiceOwnerScope::Project =>
                {
                    return Err(ServicesError::new(
                        403,
                        "not_service_owner",
                        format!(
                            "only the owner can turn project service `{}` back into a session service",
                            request.slug
                        ),
                    ));
                }
                (Some(scope), _) => scope,
                (None, Some(existing)) => existing.owner_scope,
                (None, None) => ServiceOwnerScope::Session,
            };
            // A project service re-registered by an agent that manages it
            // (e.g. its Director) keeps its registrant and its project.
            let (owner, project) = match &existing {
                Some(existing)
                    if matches!(caller, Caller::Agent { .. })
                        && (existing.owner_scope == ServiceOwnerScope::Project
                            || existing.owner_cutex_session_id != owner) =>
                {
                    (
                        existing.owner_cutex_session_id.clone(),
                        existing.project_id.clone(),
                    )
                }
                _ => (owner.clone(), project.clone()),
            };
            if owner_scope == ServiceOwnerScope::Project && project.is_none() {
                return Err(project_scope_unavailable("a project service needs a projectId"));
            }
            let check = MutationCheck {
                static_root_approval: root_review(
                    checked_root.as_ref(),
                    existing.as_ref().and_then(|r| r.root.as_deref()),
                ),
            };
            if commit && !request.static_root_approved {
                if let (Some(root), Some(review)) = (&request.root, &check.static_root_approval) {
                    return Err(super::static_files::approval_missing(root, review));
                }
            }
            let now = now_rfc3339();
            let lifetime = requested_lifetime.unwrap_or_else(|| {
                existing.as_ref().map(|r| r.lifetime).unwrap_or(
                    if matches!(caller, Caller::Owner) {
                        ServiceLifetime::Persistent
                    } else if runtime == ServiceRuntime::External {
                        registry.settings.agent_external_default_lifetime
                    } else {
                        ServiceLifetime::Ephemeral
                    },
                )
            });
            let requested_purpose = request
                .purpose
                .as_deref()
                .map(validate_purpose)
                .transpose()?;
            if lifetime != ServiceLifetime::Persistent && requested_purpose.is_some() {
                return Err(ServicesError::bad_request(
                    "purpose is only valid for persistent services",
                ));
            }
            let purpose_owner_set = existing
                .as_ref()
                .is_some_and(|record| record.purpose_owner_set)
                || (matches!(caller, Caller::Owner) && request.purpose.is_some());
            let purpose = if lifetime == ServiceLifetime::Persistent {
                if existing
                    .as_ref()
                    .is_some_and(|record| record.purpose_owner_set)
                    && matches!(caller, Caller::Agent { .. })
                {
                    existing.as_ref().and_then(|record| record.purpose.clone())
                } else {
                    requested_purpose
                        .or_else(|| existing.as_ref().and_then(|record| record.purpose.clone()))
                }
            } else {
                None
            };
            let idle_stop_preset = super::idle::policy(runtime, lifetime, request.idle_stop_preset.as_deref(), existing.as_ref(), purpose.as_deref())?;
            let mut record = ServiceRecord {
                remote_access: existing.as_ref().is_some_and(|r| r.remote_access && r.owner_cutex_session_id == owner),
                proxy_host_header: validate_proxy_host_header(
                    request.proxy_host_header.as_deref().unwrap_or("preserve"),
                )?,
                slug: request.slug.clone(),
                display_name: display_name.clone(),
                host: host.clone(),
                port,
                path: path.clone(),
                owner_cutex_session_id: owner.clone(),
                project_id: project.clone(),
                owner_scope,
                runtime,
                lifetime,
                purpose,
                purpose_owner_set: lifetime == ServiceLifetime::Persistent && purpose_owner_set,
                idle_ttl_minutes: request
                    .idle_ttl_minutes
                    .or_else(|| existing.as_ref().and_then(|r| r.idle_ttl_minutes)),
                pinned: request
                    .pinned
                    .unwrap_or_else(|| existing.as_ref().is_some_and(|r| r.pinned)),
                group_name: existing.as_ref().and_then(|r| r.group_name.clone()),
                starred: existing.as_ref().is_some_and(|r| r.starred),
                sort_order: existing.as_ref().map_or(0, |r| r.sort_order),
                note: existing.as_ref().and_then(|r| r.note.clone()),
                hidden: existing.as_ref().is_some_and(|r| r.hidden),
                archived: existing.as_ref().is_some_and(|r| r.archived),
                archived_at: existing.as_ref().and_then(|r| r.archived_at.clone()),
                retention_started_at: existing
                    .as_ref()
                    .and_then(|r| r.retention_started_at.clone()),
                root: root.clone(),
                command: request.command.clone(),
                cwd: cwd.clone(),
                env: env.clone(),
                login_link_command: request.login_link_command.clone(),
                stopped: existing.as_ref().is_some_and(|r| r.archived || (runtime.supervised() && r.stopped)),
                idle_stop_preset,
                idle_policy_migrated: request.idle_stop_preset.is_some() || existing.as_ref().is_none_or(|record| record.idle_policy_migrated),
                stopped_idle_at: existing.as_ref().filter(|_| runtime.supervised() && lifetime == ServiceLifetime::Persistent).and_then(|r| r.stopped_idle_at.clone()),
                idle_wake_failed_at: existing.as_ref().filter(|_| runtime.supervised() && lifetime == ServiceLifetime::Persistent).and_then(|r| r.idle_wake_failed_at.clone()),
                idle_wake_failure_code: existing.as_ref().filter(|_| runtime.supervised() && lifetime == ServiceLifetime::Persistent).and_then(|r| r.idle_wake_failure_code.clone()),
                restart_requested_at: existing
                    .as_ref()
                    .and_then(|record| record.restart_requested_at.clone()),
                port_allocated,
                ceiling: ceiling_for(runtime),
                provenance: Some(provenance_for(caller)),
                tile: tile.clone(),
                tile_path: tile_path.clone(),
                created_at: existing
                    .as_ref()
                    .map(|record| record.created_at.clone())
                    .unwrap_or_else(|| chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)),
                updated_at: now,
                notification_instance: existing.as_ref().and_then(|record| record.notification_instance.clone()),
            };
            if existing.as_ref().is_some_and(|before| changed_content_by_nonregistrant(before, &record, caller)) {
                record.remote_access = false;
            }
            validate_runtime_fields(&record)?;
            let unchanged = existing.as_ref().is_some_and(|existing| {
                ServiceRecord {
                    updated_at: existing.updated_at.clone(),
                    ..record.clone()
                } == *existing
            });
            if unchanged {
                return Ok((existing.unwrap(), false, check));
            }
            if let Some(before) = existing.as_ref().filter(|before| {
                commit && change_notice::eligible(before, caller)
            }) {
                change_notice::record(registry, before, Some(&record), &actor,
                    NoticeAction::Update, None, chrono::Utc::now(), access.director(before));
            }
            registry.tombstones.remove(&record.slug);
            if existing.is_none() && commit {
                super::lifecycle::for_store(self).forget(&record.slug);
            }
            registry
                .services
                .insert(record.slug.clone(), record.clone());
            Ok((record, existing.is_none(), check))
        };
        if commit {
            self.mutate(apply)
        } else {
            self.dry_run(apply)
        }
    }

    pub fn update(
        &self,
        slug: &str,
        request: UpdateRequest,
        caller: &Caller,
    ) -> ServicesResult<ServiceRecord> {
        self.update_inner(slug, request, caller, true, None)
            .map(|(record, _)| record)
    }

    pub fn update_if_unchanged(
        &self,
        slug: &str,
        request: UpdateRequest,
        caller: &Caller,
        expected: &ServiceRecord,
    ) -> ServicesResult<ServiceRecord> {
        self.update_inner(slug, request, caller, true, Some(expected))
            .map(|(record, _)| record)
    }

    /// Validate an update like `update` without changing anything.
    pub fn validate_update(
        &self,
        slug: &str,
        request: UpdateRequest,
        caller: &Caller,
    ) -> ServicesResult<MutationCheck> {
        self.preview_update(slug, request, caller)
            .map(|(_, check)| check)
    }

    /// Validate an update like `update` and return the record it would
    /// produce (nothing is written), so a caller can compare the effective
    /// command / cwd / env / runtime with the stored record.
    pub fn preview_update(
        &self,
        slug: &str,
        request: UpdateRequest,
        caller: &Caller,
    ) -> ServicesResult<(ServiceRecord, MutationCheck)> {
        self.update_inner(slug, request, caller, false, None)
    }

    pub fn preview_update_if_unchanged(
        &self,
        slug: &str,
        request: UpdateRequest,
        caller: &Caller,
        expected: &ServiceRecord,
    ) -> ServicesResult<(ServiceRecord, MutationCheck)> {
        self.update_inner(slug, request, caller, false, Some(expected))
    }

    fn update_inner(
        &self,
        slug: &str,
        request: UpdateRequest,
        caller: &Caller,
        commit: bool,
        expected: Option<&ServiceRecord>,
    ) -> ServicesResult<(ServiceRecord, MutationCheck)> {
        change_notice::validate_reason(request.reason.as_deref())?;
        if matches!(caller, Caller::Agent { .. })
            && (request.remote_access.is_some()
                || request.if_registration.is_some()
                || request.owner_cutex_session_id.is_some()
                || request.project_id.is_some()
                || request.pinned.is_some()
                || request.purpose.is_some()
                || request.group_name.is_some()
                || request.starred.is_some()
                || request.sort_order.is_some()
                || request.note.is_some()
                || request.hidden.is_some()
                || request.archived.is_some())
        {
            return Err(ServicesError::bad_request(
                "remoteAccess, owner, project, retention pin and organisation are owner only",
            ));
        }
        let requested_scope = request
            .owner_scope
            .as_deref()
            .map(ServiceOwnerScope::parse)
            .transpose()?;
        let host = self.host.clone();
        let access = ManagementAccess::read(caller);
        let actor = NoticeActor::for_caller(caller);
        let apply = |registry: &mut Registry| {
            let mut check = MutationCheck::default();
            let mut record = registry
                .services
                .get(slug)
                .cloned()
                .ok_or_else(|| ServicesError::not_found(slug))?;
            ensure_owns(&record, caller, &access)?;
            ensure_unchanged(Some(&record), expected.map(Some))?;
            let before = record.clone();
            if let Some(expected) = &request.if_registration {
                if expected.created_at != record.created_at
                    || expected.owner_cutex_session_id != record.owner_cutex_session_id
                {
                    return Err(ServicesError::new(409, "service_registration_changed",
                        "The service registration changed; refresh before changing it."));
                }
            }
            if let Some(scope) = requested_scope {
                if let Caller::Agent { cutex_session_id, project_id } = caller {
                    if scope != record.owner_scope && record.owner_cutex_session_id.as_deref() != Some(cutex_session_id.as_str()) {
                        return Err(ServicesError::new(403, "not_service_owner", "Only the owner can change another registrant's service scope"));
                    }
                    if scope == ServiceOwnerScope::Session
                        && record.owner_scope == ServiceOwnerScope::Project
                    {
                        return Err(ServicesError::new(
                            403,
                            "not_service_owner",
                            format!(
                                "only the owner can turn project service `{slug}` back into a session service"
                            ),
                        ));
                    }
                    if scope == ServiceOwnerScope::Project
                        && record.owner_scope == ServiceOwnerScope::Session
                        && (record.project_id.is_none() || record.project_id != *project_id)
                    {
                        return Err(project_scope_unavailable(
                            "only a service of your current project can become a project service",
                        ));
                    }
                }
                record.owner_scope = scope;
            }
            if let Some(value) = &request.proxy_host_header {
                record.proxy_host_header = validate_proxy_host_header(value)?;
            }
            if let Some(lifetime) = &request.lifetime {
                record.lifetime = ServiceLifetime::parse(lifetime)?;
                if record.lifetime == ServiceLifetime::Ephemeral {
                    record.purpose = None;
                    record.purpose_owner_set = false;
                }
            }
            if let Some(purpose) = &request.purpose {
                if record.lifetime != ServiceLifetime::Persistent {
                    return Err(ServicesError::bad_request(
                        "purpose is only valid for persistent services",
                    ));
                }
                record.purpose = purpose.as_deref().map(validate_purpose).transpose()?;
                record.purpose_owner_set = true;
            }
            if let Some(minutes) = request.idle_ttl_minutes {
                validate_idle_ttl(minutes, &registry.settings)?;
                record.idle_ttl_minutes = minutes;
            }
            if let Some(pinned) = request.pinned {
                record.pinned = pinned;
            }
            if let Some(remote_access) = request.remote_access {
                record.remote_access = remote_access;
            }
            if let Some(group) = &request.group_name {
                record.group_name = group
                    .as_deref()
                    .map(|value| validate_owner_text(value, 80, "groupName"))
                    .transpose()?;
            }
            if let Some(starred) = request.starred {
                record.starred = starred;
            }
            if let Some(sort_order) = request.sort_order {
                record.sort_order = sort_order;
            }
            if let Some(note) = &request.note {
                record.note = note
                    .as_deref()
                    .map(|value| validate_owner_text(value, 1000, "note"))
                    .transpose()?;
            }
            if let Some(hidden) = request.hidden {
                record.hidden = hidden;
            }
            if let Some(archived) = request.archived {
                let was_archived = record.archived;
                record.archived = archived;
                if archived {
                    record.hidden = true;
                    record.stopped = true;
                    record.archived_at = Some(now_rfc3339());
                } else {
                    record.archived_at = None;
                    if was_archived && record.lifetime == ServiceLifetime::Ephemeral {
                        record.retention_started_at = Some(now_rfc3339());
                    }
                }
            }
            if let Some(root) = &request.root {
                let checked = super::static_files::check_root(root, &self.dir, caller)?;
                check.static_root_approval = root_review(Some(&checked), before.root.as_deref());
                if commit && !request.static_root_approved {
                    if let Some(review) = &check.static_root_approval {
                        return Err(super::static_files::approval_missing(root, review));
                    }
                }
                record.root = Some(checked.path);
            }
            if let Some(name) = &request.display_name {
                record.display_name = validate_display_name(name)?;
            }
            if let Some(path) = &request.path {
                record.path = path.as_deref().map(validate_path).transpose()?;
            }
            if let Some(port) = request.port {
                if port == 0 {
                    return Err(ServicesError::bad_request("port must be 1-65535"));
                }
                port_conflict(registry, slug, &host, port)?;
                record.port = port;
                record.port_allocated = false;
            }
            if let Some(runtime) = &request.runtime {
                record.runtime = ServiceRuntime::parse(runtime).ok_or_else(|| {
                    ServicesError::bad_request("runtime must be external, managed, worker or static")
                })?;
            }
            if let Some(command) = &request.command {
                if let Some(command) = command {
                    validate_command(command)?;
                }
                record.command = command.clone();
            }
            if let Some(cwd) = &request.cwd {
                record.cwd = cwd.as_deref().map(validate_cwd).transpose()?;
            }
            if let Some(command) = &request.login_link_command {
                owner_only_login_link(caller)?;
                if let Some(command) = command {
                    validate_command(command)?;
                }
                record.login_link_command = command.clone();
            }
            if let Some(env) = &request.env {
                for (key, value) in env {
                    validate_env_entry(key, value.as_deref())?;
                    match value {
                        Some(value) => {
                            record.env.insert(key.clone(), value.clone());
                        }
                        None => {
                            record.env.remove(key);
                        }
                    }
                }
                if record.env.len() > MAX_ENV_ENTRIES {
                    return Err(ServicesError::bad_request("too many env entries"));
                }
            }
            if let Some(owner) = &request.owner_cutex_session_id {
                record.owner_cutex_session_id =
                    owner.as_deref().map(validate_session_id).transpose()?;
            }
            if record.owner_cutex_session_id != before.owner_cutex_session_id {
                record.remote_access = false;
            }
            if let Some(project) = &request.project_id {
                record.project_id = project.as_deref().map(validate_project_id).transpose()?;
            }
            if let Some(tile) = &request.tile {
                record.tile = tile
                    .as_ref()
                    .filter(|tile| !tile.is_null())
                    .map(super::tile::validate_tile_request)
                    .transpose()?;
            }
            if let Some(tile_path) = &request.tile_path {
                record.tile_path = tile_path
                    .as_deref()
                    .map(super::tile::validate_tile_path_request)
                    .transpose()?;
            }
            if record.runtime != ServiceRuntime::External
                && before.runtime == ServiceRuntime::External
            {
                record.stopped = false;
            }
            if record.runtime == ServiceRuntime::Static {
                if request.port.is_some() || request.env.is_some() {
                    return Err(ServicesError::bad_request("static forbids port and env"));
                }
                record.port = 0;
                record.port_allocated = false;
            }
            if record.runtime != before.runtime && (!record.runtime.has_view() || !before.runtime.has_view()) {
                return Err(ServicesError::bad_request("worker runtime cannot be changed in place; unregister and register a new service"));
            }
            if record.archived {
                record.stopped = true;
            }
            if record.owner_scope == ServiceOwnerScope::Project && record.project_id.is_none() {
                return Err(project_scope_unavailable("a project service needs a projectId"));
            }
            record.idle_policy_migrated |= request.idle_stop_preset.is_some();
            record.idle_stop_preset = super::idle::policy(record.runtime, record.lifetime, request.idle_stop_preset.as_deref(), Some(&before), record.purpose.as_deref())?;
            if !super::idle::eligible(&record) || record.stopped || record.archived {
                record.stopped_idle_at = None;
                record.idle_wake_failed_at = None;
            }
            if changed_content_by_nonregistrant(&before, &record, caller) {
                record.remote_access = false;
            }
            validate_runtime_fields(&record)?;
            record.ceiling = ceiling_for(record.runtime);
            if record != before {
                record.updated_at = now_rfc3339();
                if commit && change_notice::eligible(&before, caller) {
                    change_notice::record(registry, &before, Some(&record), &actor,
                        NoticeAction::Update, request.reason.as_deref(), chrono::Utc::now(), access.director(&before));
                }
                registry.services.insert(slug.to_string(), record.clone());
            }
            Ok((record, check))
        };
        if commit {
            self.mutate(apply)
        } else {
            self.dry_run(apply)
        }
    }

    pub fn remove(&self, slug: &str, caller: &Caller) -> ServicesResult<ServiceRecord> {
        self.remove_with_reason(slug, caller, None)
    }

    pub fn remove_with_reason(&self, slug: &str, caller: &Caller, reason: Option<&str>) -> ServicesResult<ServiceRecord> {
        self.remove_inner(slug, caller, None, reason)
    }

    /// Approval applies to the exact record shown to the owner. Never delete
    /// a replacement or a record changed while the approval was outstanding.
    pub fn remove_if_unchanged(
        &self,
        slug: &str,
        caller: &Caller,
        expected: &ServiceRecord,
    ) -> ServicesResult<ServiceRecord> {
        self.remove_if_unchanged_with_reason(slug, caller, expected, None)
    }

    pub fn remove_if_unchanged_with_reason(&self, slug: &str, caller: &Caller, expected: &ServiceRecord,
        reason: Option<&str>) -> ServicesResult<ServiceRecord> {
        self.remove_inner(slug, caller, Some(expected), reason)
    }

    fn remove_inner(
        &self,
        slug: &str,
        caller: &Caller,
        expected: Option<&ServiceRecord>,
        reason: Option<&str>,
    ) -> ServicesResult<ServiceRecord> {
        change_notice::validate_reason(reason)?;
        let access = ManagementAccess::read(caller);
        let actor = NoticeActor::for_caller(caller);
        self.mutate(|registry| {
            let record = registry
                .services
                .get(slug)
                .cloned()
                .ok_or_else(|| ServicesError::not_found(slug))?;
            ensure_owns(&record, caller, &access)?;
            if expected.is_some_and(|expected| expected != &record) {
                return Err(ServicesError::new(
                    409,
                    "service_changed",
                    "service changed while confirmation was pending; inspect it and retry",
                ));
            }
            if record.archived && matches!(caller, Caller::Agent { .. }) {
                return Err(ServicesError::new(
                    409,
                    "service_archived",
                    "the owner archived this service; only the owner can restore or remove it",
                ));
            }
            if change_notice::eligible(&record, caller) {
                change_notice::record(registry, &record, None, &actor,
                    NoticeAction::Unregister, reason, chrono::Utc::now(), access.director(&record));
            }
            registry.services.remove(slug);
            super::lifecycle::for_store(self).forget(slug);
            Ok(record)
        })
    }

    /// A deleted session no longer registers its project services: they stay
    /// (managed by the project's Director and the owner) with the registrant
    /// cleared. Session services are untouched (they block the delete).
    /// Returns the affected slugs.
    pub fn forget_registrant(&self, cutex_session_id: &str) -> ServicesResult<Vec<String>> {
        self.mutate(|registry| {
            let mut slugs = Vec::new();
            for record in registry.services.values_mut() {
                if record.owner_scope == ServiceOwnerScope::Project
                    && record.owner_cutex_session_id.as_deref() == Some(cutex_session_id)
                {
                    record.owner_cutex_session_id = None;
                    record.remote_access = false;
                    record.updated_at = now_rfc3339();
                    slugs.push(record.slug.clone());
                }
            }
            Ok(slugs)
        })
    }

    /// Session-scope registrations on Shelf survive; their project grouping
    /// was only a reference to the former project.
    pub(crate) fn forget_deleted_project_group(&self, project: &str) -> ServicesResult<()> {
        if !self.load()?.services.values().any(|row| row.owner_scope.is_session()
            && row.project_id.as_deref() == Some(project))
        {
            return Ok(());
        }
        self.mutate(|registry| {
            for row in registry.services.values_mut().filter(|row| row.owner_scope.is_session()
                && row.project_id.as_deref() == Some(project))
            {
                row.project_id = None;
                row.updated_at = now_rfc3339();
            }
            Ok(())
        })
    }

    /// Ask the supervisor (which may run in another process) to restart a
    /// running managed service with its unchanged command: records a new
    /// `restartRequestedAt` that the supervisor picks up on its next pass
    /// (`service_restart`). Only the owner of the record; managed services
    /// only; a service the owner stopped stays stopped (409).
    pub fn request_restart(&self, slug: &str, caller: &Caller) -> ServicesResult<ServiceRecord> {
        self.request_restart_with_reason(slug, caller, None)
    }

    pub fn request_restart_with_reason(&self, slug: &str, caller: &Caller,
        reason: Option<&str>) -> ServicesResult<ServiceRecord> {
        change_notice::validate_reason(reason)?;
        let access = ManagementAccess::read(caller);
        let actor = NoticeActor::for_caller(caller);
        self.mutate(|registry| {
            let record = registry
                .services
                .get_mut(slug)
                .ok_or_else(|| ServicesError::not_found(slug))?;
            ensure_owns(record, caller, &access)?;
            if !record.runtime.supervised() {
                return Err(ServicesError::new(
                    409,
                    "not_managed",
                    format!(
                        "service `{slug}` is {}: only managed services are run (and restarted) by cutex",
                        record.runtime.label()
                    ),
                ));
            }
            if record.archived {
                return Err(ServicesError::new(
                    409,
                    "service_archived",
                    format!("service `{slug}` is archived; only the owner can restore it"),
                ));
            }
            if record.stopped {
                return Err(ServicesError::new(
                    409,
                    "service_stopped",
                    format!("service `{slug}` was stopped by the owner; only the owner can start it again"),
                ));
            }
            let before = record.clone();
            let mut at = now_rfc3339();
            if record.restart_requested_at.as_deref() == Some(at.as_str()) {
                // Same millisecond as the previous request: still a new token.
                at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
            }
            record.restart_requested_at = Some(at);
            record.idle_wake_failed_at = None;
            let after = record.clone();
            if change_notice::eligible(&before, caller) {
                change_notice::record(registry, &before, Some(&after), &actor,
                    NoticeAction::Restart, reason, chrono::Utc::now(), access.director(&before));
            }
            Ok(after)
        })
    }

    pub fn authorize_touch(&self, slug: &str, caller: &Caller, reason: Option<&str>) -> ServicesResult<ServiceRecord> {
        change_notice::validate_reason(reason)?;
        let access = ManagementAccess::read(caller);
        let record = self.get(slug)?;
        ensure_owns(&record, caller, &access)?;
        if record.archived {
            return Err(ServicesError::new(409, "service_archived", format!("Service `{slug}` is archived")));
        }
        Ok(record)
    }

    pub fn request_stop(&self, slug: &str, caller: &Caller, reason: Option<&str>) -> ServicesResult<ServiceRecord> {
        change_notice::validate_reason(reason)?;
        let access = ManagementAccess::read(caller);
        let actor = NoticeActor::for_caller(caller);
        self.mutate(|registry| {
            let record = registry.services.get_mut(slug).ok_or_else(|| ServicesError::not_found(slug))?;
            ensure_owns(record, caller, &access)?;
            if !record.runtime.supervised() {
                return Err(ServicesError::new(409, "not_managed", format!("Cutex does not run service `{slug}`")));
            }
            if record.archived {
                return Err(ServicesError::new(409, "service_archived", format!("Service `{slug}` is archived")));
            }
            if record.stopped {
                return Ok(record.clone());
            }
            let before = record.clone();
            record.stopped = true;
            record.stopped_idle_at = None;
            record.idle_wake_failed_at = None;
            record.restart_requested_at = None;
            record.updated_at = now_rfc3339();
            let after = record.clone();
            if change_notice::eligible(&before, caller) {
                change_notice::record(registry, &before, Some(&after), &actor,
                    NoticeAction::Stop, reason, chrono::Utc::now(), access.director(&before));
            }
            Ok(after)
        })
    }

    /// Persist the managed `stopped` flag (start/stop from the owner).
    pub fn set_stopped(&self, slug: &str, stopped: bool) -> ServicesResult<ServiceRecord> {
        self.set_stopped_with_notice(slug, stopped, Some((if stopped { NoticeAction::Stop } else { NoticeAction::Start }, None)), false)
    }

    pub(super) fn set_stopped_with_notice(&self, slug: &str, stopped: bool,
        notice: Option<(NoticeAction, Option<&str>)>, preserve_owner_stop: bool) -> ServicesResult<ServiceRecord> {
        change_notice::validate_reason(notice.and_then(|(_, reason)| reason))?;
        let access = ManagementAccess::read(&Caller::Owner);
        self.mutate(|registry| {
            let record = registry
                .services
                .get_mut(slug)
                .ok_or_else(|| ServicesError::not_found(slug))?;
            if preserve_owner_stop && (record.stopped || record.archived || !record.runtime.supervised()) {
                return Err(ServicesError::new(409, "service_changed", "Service changed while restarting."));
            }
            let before = record.clone();
            if record.stopped != stopped || record.stopped_idle_at.is_some() || record.idle_wake_failed_at.is_some() {
                record.stopped = stopped;
                record.stopped_idle_at = None;
                record.idle_wake_failed_at = None;
                record.updated_at = now_rfc3339();
            }
            let after = record.clone();
            if let Some((action, reason)) = notice {
                if (before != after || matches!(action, NoticeAction::Start | NoticeAction::Restart))
                    && before.runtime.supervised() && change_notice::eligible(&before, &Caller::Owner) {
                    change_notice::record(registry, &before, Some(&after), &NoticeActor::for_caller(&Caller::Owner),
                        action, reason, chrono::Utc::now(), access.director(&before));
                }
            }
            Ok(after)
        })
    }

    pub fn update_settings(&self, patch: SettingsPatch) -> ServicesResult<ServicesSettings> {
        self.mutate(|registry| {
            let mut settings = registry.settings.clone();
            if let Some(value) = &patch.agent_external_default_lifetime {
                settings.agent_external_default_lifetime = ServiceLifetime::parse(value)?;
            }
            if let Some(value) = &patch.agent_persistent_approval {
                settings.agent_persistent_approval = AgentPersistentApproval::parse(value)?;
            }
            if let Some(value) = patch.proxy_max_connections {
                if !(16..=1024).contains(&value) {
                    return Err(ServicesError::bad_request(
                        "proxyMaxConnections must be 16-1024",
                    ));
                }
                settings.proxy_max_connections = value;
            }
            if let Some(start) = patch.port_range_start {
                settings.port_range_start = start;
            }
            if let Some(end) = patch.port_range_end {
                settings.port_range_end = end;
            }
            if settings.port_range_start < 1024
                || settings.port_range_start > settings.port_range_end
            {
                return Err(ServicesError::bad_request(
                    "port range must be within 1024-65535 with start <= end",
                ));
            }
            if let Some(v) = patch.ephemeral_idle_minutes {
                settings.ephemeral_idle_minutes = v;
            }
            if let Some(v) = patch.ephemeral_ttl_hours {
                settings.ephemeral_ttl_hours = v;
            }
            if let Some(v) = patch.reclaim_on_owner_archive {
                settings.reclaim_on_owner_archive = v;
            }
            if let Some(v) = patch.tombstone_days {
                settings.tombstone_days = v;
            }
            if let Some(v) = patch.ephemeral_max_restarts {
                settings.ephemeral_max_restarts = v;
            }
            if !(settings.ephemeral_idle_minutes == 0
                || (5..=1440).contains(&settings.ephemeral_idle_minutes))
                || !(1..=720).contains(&settings.ephemeral_ttl_hours)
                || settings.tombstone_days > 90
                || settings.ephemeral_max_restarts > 10
            {
                return Err(ServicesError::bad_request(
                    "invalid ephemeral lifecycle setting range",
                ));
            }
            registry.settings = settings.clone();
            Ok(settings)
        })
    }

    pub fn load_state(&self) -> BTreeMap<String, RuntimeSnapshot> {
        std::fs::read(self.state_path())
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default()
    }

    /// Cross-process views combine durable runtime state and fresh samples.
    pub(crate) fn load_view_state(&self) -> BTreeMap<String, RuntimeSnapshot> {
        let mut state = self.load_state();
        if let Some(samples) = std::fs::read(self.dir.join("resources.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<BTreeMap<String, super::resources::CachedSample>>(&bytes).ok())
        {
            for (slug, sample) in samples {
                if let Some(snapshot) = state.get_mut(&slug) {
                    sample.attach(snapshot);
                }
            }
        }
        state
    }

    pub(super) fn save_resources(
        &self,
        samples: &BTreeMap<String, super::resources::CachedSample>,
    ) -> anyhow::Result<()> {
        let data = serde_json::to_vec(samples)?;
        crate::config::atomic::write_private_bytes_atomic(&self.dir.join("resources.json"), &data)
    }

    pub fn save_state(&self, state: &BTreeMap<String, RuntimeSnapshot>) -> anyhow::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        crate::config::atomic::write_private_pretty_json_atomic(
            &self.state_path(),
            state,
            "services state",
        )
    }
}

fn validate_idle_ttl(minutes: Option<u32>, settings: &ServicesSettings) -> ServicesResult<()> {
    let Some(minutes) = minutes else {
        return Ok(());
    };
    let max = settings.ephemeral_ttl_hours.saturating_mul(60);
    if !(5..=max).contains(&minutes) {
        return Err(ServicesError::bad_request(format!(
            "idleTtlMinutes must be 5-{max} for this host"
        )));
    }
    Ok(())
}

fn validate_purpose(value: &str) -> ServicesResult<String> {
    match value {
        "foreground" | "background" => Ok(value.to_owned()),
        _ => Err(ServicesError::bad_request(
            "purpose must be foreground or background",
        )),
    }
}

fn validate_owner_text(value: &str, max: usize, field: &str) -> ServicesResult<String> {
    let value = value.trim();
    if value.is_empty() || value.chars().count() > max || value.chars().any(char::is_control) {
        return Err(ServicesError::bad_request(format!(
            "{field} must be 1-{max} printable characters"
        )));
    }
    Ok(value.to_owned())
}

fn read_registry(path: &Path) -> anyhow::Result<Registry> {
    #[cfg(test)]
    REGISTRY_READS.with(|count|count.set(count.get()+1));
    match std::fs::read(path) {
        Ok(bytes) => {
            let mut value: Value = serde_json::from_slice(&bytes)
                .with_context(|| format!("invalid services registry {}", path.display()))?;
            migrate_legacy_registry(&mut value);
            serde_json::from_value(value)
                .with_context(|| format!("invalid services registry {}", path.display()))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Registry::default()),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
thread_local! { pub(super) static REGISTRY_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

/// Upgrade records written before the services simplification in place. A
/// pre-v2 `pinned` belonged to the retired on-demand model, so it is dropped;
/// v2 uses `pinned` for the explicit owner keep-until-archive control.
/// `settings.idleTimeoutMinutes` is dropped, and the retired
/// `onDemand` runtime becomes `managed` with `stopped: true` (no autostart;
/// `open` / `start` bring it up). Persisted on the next registry write.
fn migrate_legacy_registry(value: &mut Value) {
    let schema_version = value
        .get("schemaVersion")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if let Some(settings) = value.get_mut("settings").and_then(Value::as_object_mut) {
        settings.remove("idleTimeoutMinutes");
    }
    let Some(services) = value.get_mut("services").and_then(Value::as_object_mut) else {
        return;
    };
    for record in services.values_mut() {
        let Some(record) = record.as_object_mut() else {
            continue;
        };
        if schema_version < 2 {
            record.remove("pinned");
        }
        let legacy_on_demand = record
            .get("runtime")
            .and_then(Value::as_str)
            .is_some_and(|runtime| matches!(runtime, "onDemand" | "on-demand" | "on_demand"));
        if legacy_on_demand {
            record.insert("runtime".into(), json!("managed"));
            record.insert("stopped".into(), json!(true));
        }
    }
}

/// Client view of a record: env values redacted (keys only), runtime facts
/// merged in, and the URLs a client opens.
pub fn service_view(record: &ServiceRecord, state: Option<&RuntimeSnapshot>) -> Value {
    let state = state.filter(|state| state.record_created_at.as_ref().is_none_or(|created| created == &record.created_at));
    let traffic = super::traffic::snapshot_for(record);
    let default_health = if record.runtime.supervised() {
        ServiceHealth::Stopped
    } else {
        ServiceHealth::Unreachable
    };
    let health = state.map(|state| state.health).unwrap_or(default_health);
    let mut view = json!({
        "proxyHost": format!("{}.svc.localhost", record.slug),
        "proxyHostHeader": record.proxy_host_header,
        "activeConnections": traffic.active_connections.max(state.map_or(0, |state| state.active_connections)),
        "leases": state.map_or(0, |state| state.leases),
        "lastTrafficAt": traffic.last_traffic_at.or_else(|| {
            super::traffic::current_traffic(record, state.and_then(|s| s.last_traffic_at.clone()))
        }),
        "slug": record.slug,
        "displayName": record.display_name,
        "host": record.host,
        "port": record.port,
        "path": record.path,
        "ownerCutexSessionId": record.owner_cutex_session_id,
        "projectId": record.project_id,
        "ownerScope": record.owner_scope.label(),
        "runtime": record.runtime.label(),
        "portAllocated": record.port_allocated,
        "createdAt": record.created_at,
        "updatedAt": record.updated_at,
        "lastSeenAt": state.and_then(|state| state.last_seen_at.clone()),
        "lastProbeAt": state.and_then(|state| state.last_probe_at.clone()),
        "health": health.label(),
        "url": record.url_for_host(&record.host),
        "localUrl": record.url_for_host("127.0.0.1"),
    });
    if let Some(reason) = state.and_then(|state| state.idle_blocked_reason.as_deref()) {
        view["idleBlockedReason"] = json!(reason);
    }
    if record.runtime.supervised() {
        view["idleStopPreset"] = json!(record.idle_stop_preset);
        view["idleStopAt"] = json!(if super::idle::eligible(record) && record.idle_stop_preset.seconds().is_some() && !record.stopped && !record.archived && record.stopped_idle_at.is_none() { state.and_then(|s| s.idle_stop_at.as_deref()) } else { None });
        view["stoppedIdleAt"] = json!(record.stopped_idle_at);
        if record.idle_wake_failed_at.is_some() {
            view["wakeFailureCode"] = json!(record.idle_wake_failure_code.as_deref().unwrap_or("service_wake_failed"));
        }
        view["idleWakeFailedAt"] = json!(record.idle_wake_failed_at);
        view["stoppedIdle"] = json!(!record.stopped && record.stopped_idle_at.is_some());
        if !record.stopped && record.stopped_idle_at.is_some() && state.is_none_or(|s| s.pid.is_none()) {
            view["health"] = json!("stoppedIdle");
        }
        view["command"] = serde_json::to_value(&record.command).unwrap_or(Value::Null);
        view["cwd"] = json!(record.cwd);
        view["envKeys"] = json!(record.env.keys().collect::<Vec<_>>());
        if record.login_link_command.is_some() {
            view["loginLinkCommand"] =
                serde_json::to_value(&record.login_link_command).unwrap_or(Value::Null);
        }
        view["stopped"] = json!(record.stopped);
        view["process"] = json!({
            "pid": state.and_then(|state| state.pid),
            "startedAt": state.and_then(|state| state.started_at.clone()),
            "restarts": state.map(|state| state.restarts).unwrap_or(0),
            "lastExitCode": state.and_then(|state| state.last_exit_code),
            "lastExitAt": state.and_then(|state| state.last_exit_at.clone()),
            "nextRestartAt": state.and_then(|state| state.next_restart_at.clone()),
        });
        if record.runtime == ServiceRuntime::Managed && !record.stopped && !record.archived && record.stopped_idle_at.is_none() {
            if let Some(sample) = state.filter(|state| state.pid.is_some())
                .and_then(|state| state.resources.as_ref()).filter(|sample| sample.current())
            {
                if let Some(rss_bytes) = sample.rss_bytes {
                    view["process"]["rssBytes"] = json!(rss_bytes);
                }
                if let Some(cpu_hundredths) = sample.cpu_hundredths {
                    view["process"]["cpuPercent"] = json!(cpu_hundredths as f64 / 100.0);
                }
                view["process"]["sampledAt"] = json!(sample.sampled_at);
            }
        }
    }
    if record.runtime == ServiceRuntime::Static {
        view["port"] = Value::Null;
        view["url"] = Value::Null;
        view["localUrl"] = Value::Null;
        view["root"] = json!(record.root);
        if state.is_none() {
            view["health"] = json!(if record
                .root
                .as_deref()
                .is_some_and(|p| Path::new(p).exists())
            {
                "reachable"
            } else {
                "unreachable"
            });
        }
    }
    view["lifetime"] = json!(record.lifetime);
    view["purpose"] = json!(record.purpose);
    view["idleTtlMinutes"] = json!(record.idle_ttl_minutes);
    view["pinned"] = json!(record.pinned);
    view["remoteAccess"] = json!(record.remote_access);
    view["groupName"] = json!(record.group_name);
    view["starred"] = json!(record.starred);
    view["sortOrder"] = json!(record.sort_order);
    view["note"] = json!(record.note);
    view["hidden"] = json!(record.hidden);
    view["archived"] = json!(record.archived);
    view["archivedAt"] = json!(record.archived_at);
    view["link"] = json!(service_link(record));
    if !record.runtime.has_view() {
        for field in ["port", "url", "localUrl", "proxyHost", "link"] {
            view[field] = Value::Null;
        }
    }
    if record.tile.is_some() {
        view["tile"] = json!(record.tile);
    }
    if record.tile_path.is_some() {
        view["tilePath"] = json!(record.tile_path);
    }
    view
}

/// Module API v1.7 decodes the key once; encode URL delimiters and existing
/// percent escapes so query strings and encoded paths survive that decoding.
pub fn service_link(record: &ServiceRecord) -> String {
    let mut link = format!("cutex:service/{}", record.slug);
    for byte in record.path.as_deref().unwrap_or("/").bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~/".contains(&byte) {
            link.push(byte as char);
        } else {
            use std::fmt::Write;
            let _ = write!(link, "%{byte:02X}");
        }
    }
    link
}

/// Filters for `GET /v2/services` / `service_list`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListFilter {
    pub project: Option<String>,
    pub owner: Option<String>,
    pub health: Option<ServiceHealth>,
    /// Owner details clients can opt into hidden/archived records. The
    /// default keeps older desktops' main list aligned with owner visibility.
    pub include_inactive: bool,
}

/// Records matching `filter`, by display name.
pub fn list_views(
    registry: &Registry,
    state: &BTreeMap<String, RuntimeSnapshot>,
    filter: &ListFilter,
) -> Vec<Value> {
    let mut records: Vec<&ServiceRecord> = registry
        .services
        .values()
        .filter(|record| filter.include_inactive || (!record.hidden && !record.archived))
        .filter(|record| {
            filter
                .project
                .as_deref()
                .is_none_or(|project| record.project_id.as_deref() == Some(project))
        })
        .filter(|record| {
            filter
                .owner
                .as_deref()
                .is_none_or(|owner| record.owner_cutex_session_id.as_deref() == Some(owner))
        })
        .collect();
    records.sort_by(|left, right| {
        left.display_name
            .to_lowercase()
            .cmp(&right.display_name.to_lowercase())
            .then_with(|| left.slug.cmp(&right.slug))
    });
    records
        .into_iter()
        .map(|record| service_view(record, state.get(&record.slug)))
        .filter(|view| {
            filter
                .health
                .is_none_or(|health| view["health"] == health.label())
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_store() -> ServiceStore {
        let dir = std::env::temp_dir().join(format!(
            "cutex-services-store-{}",
            uuid::Uuid::new_v4().simple()
        ));
        ServiceStore::new(dir, "testhost").with_port_probe(|_| true)
    }

    fn agent(session: &str) -> Caller {
        Caller::Agent {
            cutex_session_id: session.to_string(),
            project_id: Some("project-a".to_string()),
        }
    }

    #[test]
    fn login_link_command_is_owner_only_and_managed_only() {
        let store = temp_store();
        let login = || Some(ServiceCommand::Shell("app url".into()));
        let managed = |slug: &str| RegisterRequest {
            slug: slug.into(),
            runtime: Some("managed".into()),
            command: Some(ServiceCommand::Shell("app serve {port}".into())),
            login_link_command: login(),
            ..Default::default()
        };
        let error = store
            .register(managed("agent-one"), &agent(S1))
            .unwrap_err();
        assert_eq!((error.status, error.code), (403, "owner_only"));
        let error = store
            .register(
                RegisterRequest {
                    slug: "ext".into(),
                    port: Some(31001),
                    login_link_command: login(),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap_err();
        assert_eq!(error.status, 400);
        let (record, _) = store.register(managed("owned"), &Caller::Owner).unwrap();
        assert_eq!(record.login_link_command, login());
        let view = service_view(&record, None);
        assert_eq!(view["loginLinkCommand"], "app url");
        // Reloaded from disk unchanged; PATCH null clears it; agents cannot set it.
        assert_eq!(store.get("owned").unwrap().login_link_command, login());
        let error = store
            .update(
                "owned",
                serde_json::from_value(serde_json::json!({"loginLinkCommand": "x"})).unwrap(),
                &agent(S1),
            )
            .unwrap_err();
        assert_eq!(error.status, 403);
        let cleared = store
            .update(
                "owned",
                serde_json::from_value(serde_json::json!({"loginLinkCommand": null})).unwrap(),
                &Caller::Owner,
            )
            .unwrap();
        assert_eq!(cleared.login_link_command, None);
        assert!(service_view(&cleared, None)
            .get("loginLinkCommand")
            .is_none());
        let _ = std::fs::remove_dir_all(store.dir());
    }

    const S1: &str = "cutex.00000000-0000-0000-0000-000000000001";
    const S2: &str = "cutex.00000000-0000-0000-0000-000000000002";

    fn register(slug: &str) -> RegisterRequest {
        RegisterRequest {
            slug: slug.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn remote_access_is_owner_patch_only_and_resets_on_new_registration() {
        let store = temp_store();
        let (record, _) = store.register(register("remote"), &agent(S1)).unwrap();
        assert!(!record.remote_access);
        assert_eq!(service_view(&record, None)["remoteAccess"], false);
        for value in [true, false] {
            assert!(serde_json::from_value::<RegisterRequest>(json!({"slug":"remote", "remoteAccess":value})).is_err());
            let patch = serde_json::from_value(json!({"remoteAccess":value})).unwrap();
            assert!(store.update("remote", patch, &agent(S1)).is_err());
        }
        let patch = serde_json::from_value(json!({"remoteAccess":true})).unwrap();
        let enabled = store.update("remote", patch, &Caller::Owner).unwrap();
        assert!(enabled.remote_access);
        assert!(store.get("remote").unwrap().remote_access);
        assert_eq!(service_view(&enabled, None)["remoteAccess"], true);
        assert_eq!(record.launch_fingerprint(), enabled.launch_fingerprint());
        // Repeating the same agent's registration is an upsert, not a new grant.
        assert!(store.register(register("remote"), &agent(S1)).unwrap().0.remote_access);
        store.update("remote", UpdateRequest { display_name:Some("New title".into()), ..Default::default() }, &agent(S1)).unwrap();
        assert!(store.get("remote").unwrap().remote_access);
        // A new registrant cannot inherit the previous owner's grant, even when
        // a project Director was permitted to manage the existing service.
        let reassigned = store.update("remote", UpdateRequest {
            owner_cutex_session_id:Some(Some(S2.into())), remote_access:Some(true), ..Default::default()
        }, &Caller::Owner).unwrap();
        assert!(!reassigned.remote_access);
        store.update("remote", UpdateRequest { remote_access:Some(true), ..Default::default() }, &Caller::Owner).unwrap();
        assert_eq!(store.register(register("remote"), &agent(S1)).unwrap_err().code, "slug_taken");
        assert!(store.register(register("remote"), &agent(S2)).unwrap().0.remote_access);
        store.remove("remote", &Caller::Owner).unwrap();
        assert!(!store.register(register("remote"), &agent(S1)).unwrap().0.remote_access);
        std::fs::remove_dir_all(store.dir()).unwrap();
    }

    #[test]
    fn remote_access_persistence_is_additive_and_absent_is_false() {
        let store = temp_store();
        let (record, _) = store.register(register("remote"), &Caller::Owner).unwrap();
        let old = serde_json::to_value(&record).unwrap();
        assert!(old.get("remoteAccess").is_none());
        assert!(!serde_json::from_value::<ServiceRecord>(old.clone()).unwrap().remote_access);
        let mut future = old;
        future["remoteAccess"] = json!(true);
        future["futureAdditiveField"] = json!("ignored");
        assert!(serde_json::from_value::<ServiceRecord>(future).unwrap().remote_access);
        store.update("remote", UpdateRequest { remote_access:Some(true), ..Default::default() }, &Caller::Owner).unwrap();
        let disk = std::fs::read_to_string(store.dir().join(REGISTRY_FILE)).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&disk).unwrap()["services"]["remote"]["remoteAccess"], true);
        store.update("remote", UpdateRequest { remote_access:Some(false), ..Default::default() }, &Caller::Owner).unwrap();
        assert!(!store.get("remote").unwrap().remote_access);
        std::fs::remove_dir_all(store.dir()).unwrap();
    }

    #[test]
    fn remote_access_grant_fences_registration_and_registrant_removal() {
        let store = temp_store();
        let request = RegisterRequest { owner_scope:Some("project".into()), ..register("remote") };
        let (record, _) = store.register(request, &agent(S1)).unwrap();
        let stale = UpdateRequest {
            remote_access:Some(true),
            if_registration:Some(ServiceRegistration { created_at:"stale".into(), owner_cutex_session_id:Some(S1.into()) }),
            ..Default::default()
        };
        assert_eq!(store.update("remote", stale, &Caller::Owner).unwrap_err().code, "service_registration_changed");
        assert!(!store.get("remote").unwrap().remote_access);
        let valid = UpdateRequest {
            remote_access:Some(true),
            if_registration:Some(ServiceRegistration { created_at:record.created_at, owner_cutex_session_id:Some(S1.into()) }),
            ..Default::default()
        };
        assert!(store.update("remote", valid, &Caller::Owner).unwrap().remote_access);
        store.forget_registrant(S1).unwrap();
        let detached = store.get("remote").unwrap();
        assert!(detached.owner_cutex_session_id.is_none());
        assert!(!detached.remote_access);
        std::fs::remove_dir_all(store.dir()).unwrap();
    }

    #[test]
    fn slug_validation() {
        for ok in ["a", "web", "my-app-2", "0x"] {
            assert!(validate_slug(ok).is_ok(), "{ok}");
        }
        for bad in ["", "-a", "a-", "A", "a_b", "a b", &"x".repeat(64)] {
            assert!(validate_slug(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn lifetime_defaults_settings_and_slug_reuse() {
        let store = temp_store();
        let (owner, _) = store.register(register("owner"), &Caller::Owner).unwrap();
        let (agent, _) = store.register(register("agent"), &agent(S1)).unwrap();
        assert_eq!(owner.lifetime, ServiceLifetime::Persistent);
        assert_eq!(agent.lifetime, ServiceLifetime::Ephemeral);
        let mut legacy = serde_json::to_value(&owner).unwrap();
        legacy.as_object_mut().unwrap().remove("lifetime");
        assert_eq!(
            serde_json::from_value::<ServiceRecord>(legacy)
                .unwrap()
                .lifetime,
            ServiceLifetime::Persistent
        );
        for invalid in [
            json!({"ephemeralIdleMinutes":4}),
            json!({"ephemeralTtlHours":721}),
            json!({"tombstoneDays":91}),
            json!({"ephemeralMaxRestarts":11}),
        ] {
            assert!(store
                .update_settings(serde_json::from_value(invalid).unwrap())
                .is_err());
        }
        store
            .mutate(|registry| {
                registry.services.remove("agent");
                registry.tombstones.insert(
                    "agent".into(),
                    super::super::lifecycle::tombstone(&agent, "idle", chrono::Utc::now()),
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(store.get("agent").unwrap_err().status, 410);
        store.register(register("agent"), &Caller::Owner).unwrap();
        assert!(store.get_tombstone("agent").unwrap().is_none());
        std::fs::remove_dir_all(store.dir()).unwrap();
    }

    #[test]
    fn static_services_have_no_port_and_cannot_publish_home() {
        let base =
            std::env::temp_dir().join(format!("cutex-static-store-{}", uuid::Uuid::new_v4()));
        let store = ServiceStore::new(base.join("home/services"), "host");
        let pages = base.join("pages");
        std::fs::create_dir_all(&pages).unwrap();
        std::fs::create_dir_all(store.dir()).unwrap();
        std::fs::write(pages.join("report.html"), "ok").unwrap();
        let mut request = register("report");
        request.runtime = Some("static".into());
        request.root = Some(pages.display().to_string());
        let (record, _) = store.register(request.clone(), &Caller::Owner).unwrap();
        assert_eq!(record.port, 0);
        assert!(!record.port_allocated);
        let view = service_view(&record, None);
        assert!(view["port"].is_null() && view["url"].is_null() && view["localUrl"].is_null());
        assert_eq!(view["health"], "reachable");
        request.slug = "second".into();
        request.root = Some(pages.join("report.html").display().to_string());
        store.register(request.clone(), &Caller::Owner).unwrap();
        request.slug = "forbidden".into();
        request.root = Some(base.join("home").display().to_string());
        assert_eq!(
            store
                .register(request.clone(), &Caller::Owner)
                .unwrap_err()
                .code,
            "static_root_forbidden"
        );
        request.root = Some(pages.display().to_string());
        request.port = Some(12345);
        assert!(store.register(request, &Caller::Owner).is_err());
        std::fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn migration_preserves_original_once_and_keeps_existing_persistent() {
        let store = temp_store();
        std::fs::create_dir_all(store.dir()).unwrap();
        let legacy = br#"{"revision":7,"settings":{"portRangeStart":26180,"portRangeEnd":26199},"services":{"old":{"slug":"old","displayName":"Old","host":"host","port":26180,"runtime":"external","createdAt":"2026-10-11T00:00:00Z","updatedAt":"2026-10-11T00:00:00Z"}}}"#;
        std::fs::write(store.registry_path(), legacy).unwrap();
        store.mutate(|_| Ok(())).unwrap();
        assert_eq!(store.load().unwrap().schema_version, 3);
        assert_eq!(
            store.get("old").unwrap().lifetime,
            ServiceLifetime::Persistent
        );
        let backup = store.dir().join("registry.json.pre-services-proxy");
        assert_eq!(std::fs::read(&backup).unwrap(), legacy);
        let migrated = std::fs::read(store.registry_path()).unwrap();
        store.mutate(|_| Ok(())).unwrap();
        assert_eq!(std::fs::read(store.registry_path()).unwrap(), migrated);
        store.register(register("new"), &Caller::Owner).unwrap();
        assert_eq!(std::fs::read(backup).unwrap(), legacy);
        std::fs::remove_dir_all(store.dir()).unwrap();
    }

    #[test]
    fn previous_build_rollback_blockers_track_r258_service_intent() {
        let store = temp_store();
        assert!(!store.has_previous_build_rollback_blockers().unwrap());
        store.register(register("plain"), &Caller::Owner).unwrap();
        assert!(!store.has_previous_build_rollback_blockers().unwrap());
        store.update(
            "plain",
            serde_json::from_value(json!({"groupName":"Work","starred":true})).unwrap(),
            &Caller::Owner,
        ).unwrap();
        assert!(store.has_previous_build_rollback_blockers().unwrap());
        std::fs::remove_dir_all(store.dir()).unwrap();

        let store = temp_store();
        store.update_settings(SettingsPatch { ephemeral_idle_minutes: Some(0), ..Default::default() }).unwrap();
        assert!(store.has_previous_build_rollback_blockers().unwrap());
        std::fs::remove_dir_all(store.dir()).unwrap();
    }

    #[test]
    fn external_default_setting_and_module_link_roundtrip() {
        let store = temp_store();
        store
            .update_settings(SettingsPatch {
                agent_external_default_lifetime: Some("persistent".into()),
                ..Default::default()
            })
            .unwrap();
        let caller = Caller::Agent {
            cutex_session_id: "cutex.00000000-0000-0000-0000-000000000001".into(),
            project_id: None,
        };
        let (mut record, _) = store
            .register(register("external-default"), &caller)
            .unwrap();
        assert_eq!(record.lifetime, ServiceLifetime::Persistent);
        assert!(store
            .update_settings(SettingsPatch {
                agent_external_default_lifetime: Some("forever".into()),
                ..Default::default()
            })
            .is_err());
        // agentPersistentApproval: default ask, accepts ask / off only, and a
        // registry written before the setting existed reads as ask.
        assert_eq!(
            store.load().unwrap().settings.agent_persistent_approval,
            AgentPersistentApproval::Ask
        );
        let settings = store
            .update_settings(SettingsPatch {
                agent_persistent_approval: Some("off".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(settings.agent_persistent_approval, AgentPersistentApproval::Off);
        assert_eq!(
            serde_json::to_value(&settings).unwrap()["agentPersistentApproval"],
            "off"
        );
        assert!(store
            .update_settings(SettingsPatch {
                agent_persistent_approval: Some("never".into()),
                ..Default::default()
            })
            .is_err());
        let legacy: ServicesSettings =
            serde_json::from_value(json!({"agentExternalDefaultLifetime": "persistent"})).unwrap();
        assert_eq!(legacy.agent_persistent_approval, AgentPersistentApproval::Ask);
        record.path = Some("/report%20one?q=x#part".into());
        assert_eq!(
            service_link(&record),
            "cutex:service/external-default/report%2520one%3Fq%3Dx%23part"
        );
        std::fs::remove_dir_all(store.dir()).unwrap();
    }

    #[test]
    fn allocation_skips_registry_and_os_ports() {
        let settings = ServicesSettings {
            port_range_start: 30000,
            port_range_end: 30005,
            ..Default::default()
        };
        let used: HashSet<u16> = [30000, 30001].into_iter().collect();
        assert_eq!(allocate_port(&settings, &used, |_| true), Some(30002));
        assert_eq!(
            allocate_port(&settings, &used, |port| port > 30003),
            Some(30004)
        );
        assert_eq!(allocate_port(&settings, &used, |_| false), None);
    }

    #[test]
    fn os_port_check_sees_a_bound_listener() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        assert!(!os_port_free(port));
    }

    #[test]
    fn register_allocates_persists_and_rejects_conflicts() {
        let store = temp_store();
        let (first, created) = store.register(register("web"), &Caller::Owner).unwrap();
        assert!(created);
        assert_eq!(first.port, DEFAULT_PORT_RANGE_START);
        assert!(first.port_allocated);
        assert_eq!(first.host, "testhost");
        assert_eq!(first.runtime, ServiceRuntime::External);
        let (second, _) = store.register(register("api"), &Caller::Owner).unwrap();
        assert_eq!(second.port, DEFAULT_PORT_RANGE_START + 1);
        // Same slug again from the owner: conflict.
        assert_eq!(
            store
                .register(register("web"), &Caller::Owner)
                .unwrap_err()
                .code,
            "slug_taken"
        );
        // Explicit port already registered.
        let mut clash = register("clash");
        clash.port = Some(first.port);
        assert_eq!(
            store.register(clash, &Caller::Owner).unwrap_err().code,
            "port_in_use"
        );
        let registry = store.load().unwrap();
        assert_eq!(registry.services.len(), 2);
        assert_eq!(registry.revision, 2);
        let _ = std::fs::remove_dir_all(store.dir());
    }

    #[test]
    fn supervised_runtime_requires_command_and_external_rejects_it() {
        let store = temp_store();
        let mut managed = register("m");
        managed.runtime = Some("managed".into());
        assert_eq!(
            store
                .register(managed.clone(), &Caller::Owner)
                .unwrap_err()
                .code,
            "invalid_request"
        );
        managed.command = Some(ServiceCommand::Shell("python -m http.server {port}".into()));
        managed.env = Some([("TOKEN".to_string(), "secret".to_string())].into());
        let (record, _) = store.register(managed, &Caller::Owner).unwrap();
        let view = service_view(&record, None);
        assert_eq!(view["envKeys"], json!(["TOKEN"]));
        assert!(!view.to_string().contains("secret"));
        assert_eq!(view["health"], "stopped");
        // Asks design §8.5: the record carries its execution ceiling and
        // who registered it.
        assert_eq!(record.ceiling.as_deref(), Some("unrestricted"));
        assert_eq!(
            record.provenance.as_ref().map(|p| p.registrant.as_str()),
            Some("owner")
        );
        let (plain, _) = store.register(register("plain"), &Caller::Owner).unwrap();
        assert_eq!(plain.ceiling, None);
        let mut external = register("e");
        external.command = Some(ServiceCommand::Argv(vec!["x".into()]));
        assert!(store.register(external, &Caller::Owner).is_err());
        let _ = std::fs::remove_dir_all(store.dir());
    }

    #[test]
    fn agents_own_their_services() {
        let store = temp_store();
        let (record, created) = store.register(register("mine"), &agent(S1)).unwrap();
        assert!(created);
        assert_eq!(record.owner_cutex_session_id.as_deref(), Some(S1));
        assert_eq!(record.project_id.as_deref(), Some("project-a"));
        // Re-registering its own slug is an idempotent update.
        let mut again = register("mine");
        again.path = Some("/health".into());
        let (updated, created) = store.register(again, &agent(S1)).unwrap();
        assert!(!created);
        assert_eq!(updated.port, record.port);
        assert_eq!(updated.path.as_deref(), Some("/health"));
        // Another agent cannot take, update or remove it.
        assert_eq!(
            store
                .register(register("mine"), &agent(S2))
                .unwrap_err()
                .code,
            "slug_taken"
        );
        assert_eq!(
            store
                .update("mine", UpdateRequest::default(), &agent(S2))
                .unwrap_err()
                .code,
            "not_service_owner"
        );
        assert_eq!(
            store.remove("mine", &agent(S2)).unwrap_err().code,
            "not_service_owner"
        );
        // Agents cannot claim an owner/project.
        let mut spoof = register("spoof");
        spoof.owner_cutex_session_id = Some(S2.into());
        assert!(store.register(spoof, &agent(S1)).is_err());
        // Owner-registered services are not agent-editable.
        store.register(register("owned"), &Caller::Owner).unwrap();
        assert!(store.remove("owned", &agent(S1)).is_err());
        // The owner can edit anything; the agent removes its own.
        store
            .update(
                "mine",
                UpdateRequest {
                    display_name: Some("Renamed".into()),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        store.remove("mine", &agent(S1)).unwrap();
        assert!(store.get("mine").is_err());
        let _ = std::fs::remove_dir_all(store.dir());
    }

    #[test]
    fn a_service_registered_again_does_not_inherit_the_old_traffic() {
        let store = temp_store();
        let slug = format!("rereg-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        store.register(register(&slug), &agent(S1)).unwrap();
        crate::services::traffic::touch(&slug);
        let old = store.get(&slug).unwrap();
        assert!(service_view(&old, None)["lastTrafficAt"].is_string());
        let state = RuntimeSnapshot {
            idle_blocked_reason: None,
            resources: None,
            record_created_at: None,
            active_connections: 0,
            leases: 0,
            idle_stop_at: None,
            last_traffic_at: crate::services::traffic::snapshot(&slug).last_traffic_at,
            health: ServiceHealth::Reachable,
            last_seen_at: None,
            last_probe_at: None,
            pid: None,
            started_at: None,
            restarts: 0,
            last_exit_code: None,
            last_exit_at: None,
            next_restart_at: None,
        };
        store.remove(&slug, &agent(S1)).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        // No supervisor pass in between: the process-local counters and the
        // persisted state still carry the old service's time.
        let (new, _) = store.register(register(&slug), &agent(S1)).unwrap();
        assert_ne!(new.created_at, old.created_at);
        let view = service_view(&new, Some(&state));
        assert!(view["lastTrafficAt"].is_null(), "{view}");
        crate::services::traffic::touch(&slug);
        assert!(service_view(&new, Some(&state))["lastTrafficAt"].is_string());
        crate::services::traffic::forget(&slug);
        let _ = std::fs::remove_dir_all(store.dir());
    }

    #[test]
    fn update_merges_env_and_clears_nullable_fields() {
        let store = temp_store();
        let mut request = register("svc");
        request.runtime = Some("managed".into());
        request.command = Some(ServiceCommand::Shell("serve".into()));
        request.path = Some("/x".into());
        request.env = Some([("A".to_string(), "1".to_string())].into());
        store.register(request, &Caller::Owner).unwrap();
        let patch: UpdateRequest = serde_json::from_value(
            json!({"path": null, "env": {"A": null, "B": "2"}, "port": 31000}),
        )
        .unwrap();
        let record = store.update("svc", patch, &Caller::Owner).unwrap();
        assert_eq!(record.path, None);
        assert_eq!(record.port, 31000);
        assert_eq!(record.env, [("B".to_string(), "2".to_string())].into());
        assert!(serde_json::from_value::<UpdateRequest>(json!({"bogus": 1})).is_err());
        let _ = std::fs::remove_dir_all(store.dir());
    }

    #[test]
    fn settings_patch_is_validated_and_list_filters_and_sorts_by_name() {
        let store = temp_store();
        assert!(store
            .update_settings(SettingsPatch {
                port_range_start: Some(500),
                ..Default::default()
            })
            .is_err());
        let settings = store
            .update_settings(SettingsPatch {
                port_range_start: Some(40000),
                port_range_end: Some(40010),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(settings.port_range_end, 40010);
        assert!(serde_json::from_value::<SettingsPatch>(json!({"idleTimeoutMinutes": 5})).is_err());
        let (b, _) = store.register(register("b"), &agent(S1)).unwrap();
        assert_eq!(b.port, 40000);
        let mut a = register("a");
        a.project_id = Some("project-x".into());
        store.register(a, &Caller::Owner).unwrap();
        let registry = store.load().unwrap();
        let views = list_views(&registry, &BTreeMap::new(), &ListFilter::default());
        assert_eq!(views[0]["slug"], "a");
        assert_eq!(views[1]["slug"], "b");
        assert_eq!(views[0]["pinned"], false);
        let owned = list_views(
            &registry,
            &BTreeMap::new(),
            &ListFilter {
                owner: Some(S1.into()),
                ..Default::default()
            },
        );
        assert_eq!(owned.len(), 1);
        assert_eq!(owned[0]["slug"], "b");
        let filtered = list_views(
            &registry,
            &BTreeMap::new(),
            &ListFilter {
                project: Some("project-x".into()),
                ..Default::default()
            },
        );
        assert_eq!(filtered.len(), 1);
        let by_health = list_views(
            &registry,
            &BTreeMap::new(),
            &ListFilter {
                health: Some(ServiceHealth::Reachable),
                ..Default::default()
            },
        );
        assert!(by_health.is_empty());
        let _ = std::fs::remove_dir_all(store.dir());
    }

    #[test]
    fn legacy_pinned_and_on_demand_records_load_as_managed_and_stopped() {
        let store = temp_store();
        std::fs::create_dir_all(store.dir()).unwrap();
        let legacy = json!({
            "revision": 7,
            "settings": {"portRangeStart": 24400, "portRangeEnd": 24999, "idleTimeoutMinutes": 30},
            "services": {
                "docs": {
                    "slug": "docs", "displayName": "Docs", "host": "testhost", "port": 24401,
                    "runtime": "onDemand", "command": "serve {port}", "pinned": true,
                    "stopped": false, "portAllocated": true,
                    "createdAt": "2026-10-01T00:00:00.000Z", "updatedAt": "2026-10-01T00:00:00.000Z"
                },
                "web": {
                    "slug": "web", "displayName": "Web", "host": "testhost", "port": 24402,
                    "runtime": "external", "pinned": false,
                    "createdAt": "2026-10-01T00:00:00.000Z", "updatedAt": "2026-10-01T00:00:00.000Z"
                }
            }
        });
        std::fs::write(store.registry_path(), legacy.to_string()).unwrap();
        let registry = store.load().unwrap();
        assert_eq!(registry.revision, 7);
        let docs = &registry.services["docs"];
        assert_eq!(docs.runtime, ServiceRuntime::Managed);
        assert!(docs.stopped);
        assert_eq!(registry.services["web"].runtime, ServiceRuntime::External);
        // The next write persists the migrated shape.
        store
            .update(
                "web",
                UpdateRequest {
                    display_name: Some("Web 2".into()),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        let raw = std::fs::read_to_string(store.registry_path()).unwrap();
        assert!(!raw.contains("onDemand") && !raw.contains("idleTimeout"));
        assert!(!store.get("web").unwrap().pinned);
        // The retired runtime is no longer accepted on input.
        let mut on_demand = register("od");
        on_demand.runtime = Some("onDemand".into());
        on_demand.command = Some(ServiceCommand::Shell("serve".into()));
        assert_eq!(
            store.register(on_demand, &Caller::Owner).unwrap_err().code,
            "invalid_request"
        );
        assert!(serde_json::from_value::<UpdateRequest>(json!({"pinned": true})).is_ok());
        let _ = std::fs::remove_dir_all(store.dir());
    }

    #[test]
    fn owner_can_pin_and_agent_idle_ttl_is_bounded_by_host_maximum() {
        let store = temp_store();
        let mut request = register("preview");
        request.idle_ttl_minutes = Some(120);
        let (record, _) = store.register(request, &agent(S1)).unwrap();
        assert_eq!(record.idle_ttl_minutes, Some(120));

        let mut too_long = register("too-long");
        too_long.idle_ttl_minutes = Some(24 * 60 + 1);
        assert_eq!(
            store.register(too_long, &agent(S1)).unwrap_err().code,
            "invalid_request"
        );
        assert_eq!(
            store
                .update(
                    "preview",
                    UpdateRequest {
                        pinned: Some(true),
                        ..Default::default()
                    },
                    &agent(S1),
                )
                .unwrap_err()
                .code,
            "invalid_request"
        );
        let pinned = store
            .update(
                "preview",
                UpdateRequest {
                    pinned: Some(true),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        assert!(pinned.pinned);

        store
            .update(
                "preview",
                UpdateRequest {
                    archived: Some(true),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        let restored = store
            .update(
                "preview",
                UpdateRequest {
                    archived: Some(false),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        assert!(restored.retention_started_at.is_some());

        let settings = store
            .update_settings(SettingsPatch {
                ephemeral_idle_minutes: Some(0),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(settings.ephemeral_idle_minutes, 0);
        let _ = std::fs::remove_dir_all(store.dir());
    }

    #[test]
    fn persistent_purpose_and_owner_organisation_survive_agent_reregister() {
        let store = temp_store();
        let mut request = register("dashboard");
        request.lifetime = Some("persistent".into());
        request.purpose = Some("foreground".into());
        store.register(request.clone(), &agent(S1)).unwrap();

        let organised = store
            .update(
                "dashboard",
                UpdateRequest {
                    purpose: Some(Some("background".into())),
                    group_name: Some(Some("Waveline".into())),
                    starred: Some(true),
                    sort_order: Some(-10),
                    note: Some(Some("local news backend".into())),
                    hidden: Some(true),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        assert_eq!(organised.purpose.as_deref(), Some("background"));

        request.purpose = Some("foreground".into());
        let (reregistered, created) = store.register(request, &agent(S1)).unwrap();
        assert!(!created);
        assert_eq!(reregistered.purpose.as_deref(), Some("background"));
        assert_eq!(reregistered.group_name.as_deref(), Some("Waveline"));
        assert!(reregistered.starred && reregistered.hidden);
        assert_eq!(reregistered.sort_order, -10);
        assert_eq!(reregistered.note.as_deref(), Some("local news backend"));

        let registry = store.load().unwrap();
        assert!(list_views(&registry, &BTreeMap::new(), &ListFilter::default()).is_empty());
        assert_eq!(
            list_views(
                &registry,
                &BTreeMap::new(),
                &ListFilter {
                    include_inactive: true,
                    ..Default::default()
                }
            )
            .len(),
            1
        );
        assert!(store
            .update(
                "dashboard",
                UpdateRequest {
                    group_name: Some(Some("agent-change".into())),
                    ..Default::default()
                },
                &agent(S1)
            )
            .is_err());

        let archived = store
            .update(
                "dashboard",
                UpdateRequest {
                    archived: Some(true),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        assert!(archived.archived && archived.hidden && archived.stopped);
        assert_eq!(
            store.remove("dashboard", &agent(S1)).unwrap_err().code,
            "service_archived"
        );
        let restored = store
            .update(
                "dashboard",
                UpdateRequest {
                    archived: Some(false),
                    hidden: Some(false),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        assert!(!restored.archived && !restored.hidden);
        let _ = std::fs::remove_dir_all(store.dir());
    }

    /// services-project-scope: records without the field (older daemons,
    /// rollbacks) and unknown values are session services; a session
    /// record is written without the field.
    #[test]
    fn owner_scope_defaults_to_session_and_never_widens() {
        let base = json!({"slug":"web","displayName":"Web","host":"h","port":1,"runtime":"external",
            "ownerCutexSessionId":S1,"projectId":"project-a",
            "createdAt":"2026-10-28T00:00:00.000Z","updatedAt":"2026-10-28T00:00:00.000Z"});
        let legacy: ServiceRecord = serde_json::from_value(base.clone()).unwrap();
        assert_eq!(legacy.owner_scope, ServiceOwnerScope::Session);
        assert!(serde_json::to_value(&legacy).unwrap().get("ownerScope").is_none());
        let mut future = base.clone();
        future["ownerScope"] = json!("team");
        let future: ServiceRecord = serde_json::from_value(future).unwrap();
        assert_eq!(future.owner_scope, ServiceOwnerScope::Session);
        let mut project = base;
        project["ownerScope"] = json!("project");
        let project: ServiceRecord = serde_json::from_value(project).unwrap();
        assert_eq!(project.owner_scope, ServiceOwnerScope::Project);
        assert_eq!(serde_json::to_value(&project).unwrap()["ownerScope"], "project");
        assert_eq!(service_view(&legacy, None)["ownerScope"], "session");
        assert_eq!(service_view(&project, None)["ownerScope"], "project");

        // A session service is managed only by its registrant, whatever the project.
        let member = agent(S2);
        assert!(may_manage(&legacy, &agent(S1)));
        assert!(!may_manage(&legacy, &member));
        // A project service: the registrant while in its project.
        assert!(may_manage(&project, &agent(S1)));
        assert!(!may_manage(
            &project,
            &Caller::Agent { cutex_session_id: S1.into(), project_id: None }
        ));
        assert!(!may_manage(
            &project,
            &Caller::Agent { cutex_session_id: S1.into(), project_id: Some("project-b".into()) }
        ));
        assert!(may_manage(&project, &Caller::Owner));
        // Without a projectId a project record falls back to its registrant.
        let mut orphan = project.clone();
        orphan.project_id = None;
        assert!(may_manage(&orphan, &agent(S1)));
        assert!(!may_manage(&orphan, &member));
    }

    #[test]
    fn stale_preselected_port_does_not_imply_range_exhaustion() {
        let dir = std::env::temp_dir().join(format!("cutex-port-candidate-{}", uuid::Uuid::new_v4()));
        let store = ServiceStore::new(&dir, "fixture").with_port_probe(|_| true);
        let request = register("pending");
        let candidate = store.prepare_register_port(&request).unwrap().unwrap();
        let other = store.register(register("winner"), &Caller::Owner).unwrap().0;
        assert_eq!(other.port, candidate);
        // The commit checks only its prepared candidate, even though a
        // separate preparation can immediately select another free port.
        let err = store.register_if_unchanged(request.clone(), &Caller::Owner, None, Some(candidate))
            .unwrap_err();
        assert_eq!(err.code, "port_in_use");
        assert!(!store.load().unwrap().services.contains_key("pending"));
        assert_ne!(store.prepare_register_port(&request).unwrap().unwrap(), candidate);
        assert_ne!(store.register(request, &Caller::Owner).unwrap().0.port, candidate);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn preselected_port_reserved_without_range_change_requests_a_fresh_registration() {
        // Control port reservations last for the lifetime of this process.
        if crate::test_support::test_runs_in_private_home(
            "services::store::tests::preselected_port_reserved_without_range_change_requests_a_fresh_registration",
        ) {
            return;
        }
        let store = temp_store();
        let request = register("late-reservation");
        let port = store.prepare_register_port(&request).unwrap().unwrap();
        crate::services::control_ports::note(port);
        let err = store.register_if_unchanged(request.clone(), &Caller::Owner, None, Some(port))
            .unwrap_err();
        assert_eq!((err.status, err.code), (409, "service_changed"));
        assert!(err.message.contains("reserved"));
        assert!(store.load().unwrap().services.is_empty());
        assert_ne!(store.register(request, &Caller::Owner).unwrap().0.port, port);
    }

    #[test]
    fn preselected_port_outside_updated_range_requests_a_fresh_registration() {
        let store = temp_store();
        let request = register("range-change");
        let port = store.prepare_register_port(&request).unwrap().unwrap();
        store.mutate(|registry| {
            registry.settings.port_range_start = port + 1;
            Ok(())
        }).unwrap();
        let err = store.register_if_unchanged(request.clone(), &Caller::Owner, None, Some(port))
            .unwrap_err();
        assert_eq!(err.code, "service_changed");
        assert!(store.load().unwrap().services.is_empty());
        assert!(store.register(request, &Caller::Owner).unwrap().0.port > port);
    }

    // Real sockets are required to check a bind lost between probe and commit.
    #[test]
    fn auto_port_is_probed_before_registry_commit_and_rechecked_after() {
        let dir = std::env::temp_dir().join(format!("cutex-port-recheck-{}", uuid::Uuid::new_v4()));
        let store = ServiceStore::new(&dir, "fixture");
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        store.mutate(|registry| {
            registry.settings.port_range_start = port;
            registry.settings.port_range_end = port;
            Ok(())
        }).unwrap();
        let request = register("port-race");
        assert_eq!(store.prepare_register_port(&request).unwrap(), None);
        assert_eq!(store.register(request.clone(), &Caller::Owner).unwrap_err().code, "no_free_port");
        drop(listener);
        let candidate = store.prepare_register_port(&request).unwrap();
        assert_eq!(candidate, Some(port));
        let blocked = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).unwrap();
        assert_eq!(store.register_if_unchanged(request.clone(), &Caller::Owner, None, candidate)
            .unwrap_err().code, "port_in_use");
        drop(blocked);
        assert_eq!(store.register(request, &Caller::Owner).unwrap().0.port, port);
    }

    #[test]
    fn cross_identity_touch_leaves_registry_readable_by_r320() {
        // r320 ignores additive fields, but rejects an unknown notice action.
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        enum R320Action { Update, Restart, Start, Stop, Wake, Unregister }
        #[derive(Deserialize)]
        struct R320Change { action: R320Action }
        #[derive(Deserialize)]
        struct R320Notice { changes: Vec<R320Change> }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct R320Registry { pending_service_notices: Vec<R320Notice> }

        let store = temp_store();
        store.register(register("rollback-touch"), &agent(S1)).unwrap();
        store.update("rollback-touch", UpdateRequest {
            display_name: Some("Owner update".into()), ..Default::default()
        }, &Caller::Owner).unwrap();
        let before = std::fs::read(store.registry_path()).unwrap();
        let record = store.authorize_touch("rollback-touch", &Caller::Owner, Some("real use")).unwrap();
        super::super::usage::record(&store, &record, chrono::Utc::now(), "touch").unwrap();
        let after = std::fs::read(store.registry_path()).unwrap();
        assert_eq!(after, before);
        let parsed: R320Registry = serde_json::from_slice(&after).unwrap();
        assert!(matches!(parsed.pending_service_notices[0].changes[0].action, R320Action::Update));
    }

    #[test]
    fn removal_confirmation_never_deletes_a_changed_record() {
        let store = temp_store();
        let (original, _) = store.register(register("confirmed"), &agent(S1)).unwrap();
        store.update("confirmed", UpdateRequest {
            display_name: Some("Changed".into()),
            ..Default::default()
        }, &agent(S1)).unwrap();
        assert_eq!(store.remove_if_unchanged("confirmed", &agent(S1), &original).unwrap_err().code,
            "service_changed");
        let changed = store.get("confirmed").unwrap();
        assert_eq!(changed.display_name, "Changed");
        assert_eq!(store.remove_if_unchanged("confirmed", &agent(S1), &changed).unwrap(), changed);
    }

    #[test]
    fn owner_scope_register_update_and_registrant_delete() {
        let store = temp_store();
        // New agent services stay session unless asked.
        let (plain, _) = store.register(register("plain"), &agent(S1)).unwrap();
        assert_eq!(plain.owner_scope, ServiceOwnerScope::Session);
        let scoped = |slug: &str, scope: &str| RegisterRequest {
            owner_scope: Some(scope.into()),
            ..register(slug)
        };
        let (board, _) = store.register(scoped("board", "project"), &agent(S1)).unwrap();
        assert_eq!(board.owner_scope, ServiceOwnerScope::Project);
        assert_eq!(board.project_id.as_deref(), Some("project-a"));
        let solo = Caller::Agent { cutex_session_id: S2.into(), project_id: None };
        assert_eq!(
            store.register(scoped("solo", "project"), &solo).unwrap_err().code,
            "project_scope_unavailable"
        );
        assert_eq!(store.register(scoped("bad", "team"), &agent(S1)).unwrap_err().code, "invalid_request");
        // Re-register keeps the scope; going back to session is owner only.
        assert_eq!(store.register(register("board"), &agent(S1)).unwrap().0.owner_scope, ServiceOwnerScope::Project);
        assert_eq!(
            store.register(scoped("board", "session"), &agent(S1)).unwrap_err().code,
            "not_service_owner"
        );
        let to_session: UpdateRequest = serde_json::from_value(json!({"ownerScope":"session"})).unwrap();
        assert_eq!(store.update("board", to_session.clone(), &agent(S1)).unwrap_err().code, "not_service_owner");
        // An agent promotes its own service of its current project.
        let to_project: UpdateRequest = serde_json::from_value(json!({"ownerScope":"project"})).unwrap();
        let moved = Caller::Agent { cutex_session_id: S1.into(), project_id: Some("project-b".into()) };
        assert_eq!(store.update("plain", to_project.clone(), &moved).unwrap_err().code, "project_scope_unavailable");
        assert_eq!(store.update("plain", to_project.clone(), &agent(S1)).unwrap().owner_scope, ServiceOwnerScope::Project);
        // Owner: project needs a projectId; may demote.
        assert_eq!(
            store
                .register(RegisterRequest { owner_scope: Some("project".into()), ..register("owned") }, &Caller::Owner)
                .unwrap_err()
                .code,
            "project_scope_unavailable"
        );
        let (owned, _) = store
            .register(
                RegisterRequest {
                    owner_scope: Some("project".into()),
                    project_id: Some("project-a".into()),
                    ..register("owned")
                },
                &Caller::Owner,
            )
            .unwrap();
        assert_eq!(owned.owner_scope, ServiceOwnerScope::Project);
        assert_eq!(owned.owner_cutex_session_id, None);
        // Only the project's Director (none here) and the owner manage it.
        assert!(!may_manage(&owned, &agent(S1)));
        assert_eq!(store.update("board", to_session, &Caller::Owner).unwrap().owner_scope, ServiceOwnerScope::Session);

        // Deleting the registrant clears it from project services only.
        assert_eq!(store.forget_registrant(S1).unwrap(), vec!["plain".to_string()]);
        let plain = store.get("plain").unwrap();
        assert_eq!(plain.owner_cutex_session_id, None);
        assert_eq!(plain.project_id.as_deref(), Some("project-a"));
        assert_eq!(store.get("board").unwrap().owner_cutex_session_id.as_deref(), Some(S1));
        let _ = std::fs::remove_dir_all(store.dir());
    }
}

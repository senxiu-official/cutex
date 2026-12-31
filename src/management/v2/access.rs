//! Route classification and enforcement for non-owner principals (P1 users;
//! cutex-desktop docs/research/user-isolation-p1-20261014.md §3–4; P2 access
//! r236, docs/research/user-isolation-p2-access-20261015.md: read-only
//! workspace files of visible agents, own attachments as `localImage`,
//! delegation commands on visible asks; capability `users-p2-access`).
//!
//! Every Management route has a class: `Public`, `HostRead`,
//! `Scoped(...)` (a non-owner may use it, filtered or checked against the
//! user's grant) or `OwnerOnly`. A route without a rule is `OwnerOnly`
//! (default deny); the tests enumerate every `/v2` literal of the source and
//! require an explicit rule, so a new route cannot slip through unclassified.
//!
//! The owner (root credential or an owner-bound token) never passes through
//! this gate. For a non-owner the gate either answers itself (filtered lists,
//! denials) or lets the ordinary handler run after checking the object (the
//! request then carries the root bearer, as every client-token request does).

use std::collections::HashSet;
use std::net::TcpStream;

use serde_json::{json, Value};

use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::management::server::ManagementRequestContext;
use crate::management::client_tokens::DeviceScope;
use crate::management::users::{Grant, Principal, Scope};

use super::server::write_v2_error;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    /// No principal needed (pairing).
    Public,
    /// Any authenticated principal, pending included (minimal host facts).
    HostRead,
    /// Any authenticated principal, pending included, answered by the
    /// route's own handler for the caller's own credential only (person
    /// identity challenge / claim; HostRead level; own devices, where the
    /// handler refuses a pending device with 403 `user_pending`).
    AnyPrincipal,
    /// A non-owner may use it within its grant.
    Scoped(Scoped),
    OwnerOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scoped {
    SessionList,
    SessionSearch,
    SessionRead,
    SessionAvatar,
    SessionBootstrap,
    SessionHistory,
    SessionHistoryTurn,
    SessionBlob,
    // r290 P4: scoped session content reads.
    SessionMedia,
    AttachmentRead,
    ServerRequests,
    NativeRequest,
    ServerResponse,
    CutexRequest,
    EventPage,
    EventStream,
    Summary,
    SummaryEvents,
    /// `GET /v2/projects/{id}/events[/stream]` and `/background`
    /// (project-events): a granted
    /// project; rows of visible agents (asks: visible asks; workflows: owner).
    ProjectEvents,
    ProjectAgenda,
    ProjectList,
    ProjectRead,
    ProjectIconPicture,
    AskList,
    AskRead,
    AskAnswer,
    /// `GET|PATCH /v2/users/me`: the caller's own profile.
    SelfProfile,
    /// `GET /v2/users/{id}/avatar`: checked against who the caller may see.
    UserAvatar,
    /// `GET|PUT /v2/users/me/home`, `GET|PUT|DELETE /v2/users/me/home/cover`:
    /// the caller's own home page (user-home).
    UserHome,
    UserLayout,
    /// `GET {scope}/fs/dir|file|search|watch` and `{scope}/git/status|diff`
    /// with scope `/v2/projects/{id}` (a granted project) or
    /// `/v2/sessions/{id}` (a visible agent's cwd): read-only, read grant
    /// (P2 access, capability `users-p2-access`).
    WorkspaceRead,
    /// `POST /v2/sessions/{id}/attachments`: a visible agent, `send`; the
    /// upload is recorded for the calling token (P2 access).
    AttachmentUpload,
    /// `GET /v2/artifact-store`, `GET /v2/artifact-store/{id}`,
    /// `…/versions/{n|latest}/content`, `GET|HEAD …/versions/{n|latest}/raw`,
    /// `…/diff`: artifacts of visible projects and agents, read-only
    /// (capability `user-project-roles`).
    ArtifactRead,
}

enum Matcher {
    Exact(&'static str),
    /// Textual prefix (only for `OwnerOnly` rules).
    Prefix(&'static str),
    Shape(fn(&str) -> bool),
}

struct Rule {
    /// Empty = any method.
    methods: &'static [&'static str],
    matcher: Matcher,
    class: Class,
}

const GET: &[&str] = &["GET"];
const POST: &[&str] = &["POST"];
const GET_PATCH: &[&str] = &["GET", "PATCH"];
const GET_PUT: &[&str] = &["GET", "PUT"];
const GET_PUT_DELETE: &[&str] = &["GET", "PUT", "DELETE"];
const DELETE: &[&str] = &["DELETE"];
const ANY: &[&str] = &[];

fn ask_read_shape(path: &str) -> bool {
    matches!(super::asks::parse_path(path), Some(super::asks::Route::Ask(_)))
}
fn ask_answer_shape(path: &str) -> bool {
    matches!(super::asks::parse_path(path), Some(super::asks::Route::Answer(_)))
}
fn session_read_shape(path: &str) -> bool {
    super::server::session_id_from_path(path).is_some()
}
fn bootstrap_shape(path: &str) -> bool {
    super::server::bootstrap_session_id_from_path(path).is_some()
}
fn history_shape(path: &str) -> bool {
    super::server::history_session_id_from_path(path).is_some()
        || super::agent_bus_state::history::parse_path(path).is_some()
        || super::interaction_history::session_id_from_path(path).is_some()
}
fn history_turn_shape(path: &str) -> bool {
    super::server::history_turn_path(path).is_some()
}
fn native_shape(path: &str) -> bool {
    super::server::native_request_session_id_from_path(path).is_some()
}
fn session_blob_shape(path: &str) -> bool {
    super::event_blobs::parse_path(path).is_some()
}
// r290 P4
fn session_avatar_shape(path: &str) -> bool {
    super::session_avatars::parse_path(path).is_some()
}
fn session_media_shape(path: &str) -> bool { super::media_refs::parse_path(path).is_some() }
fn attachment_read_shape(path: &str) -> bool { super::attachments::read_path(path).is_some() }
fn server_requests_shape(path: &str) -> bool { super::server_requests::session_id_from_path(path).is_some() }
fn server_response_shape(path: &str) -> bool {
    super::server::server_response_session_id_from_path(path).is_some()
}
fn cutex_request_shape(path: &str) -> bool {
    super::server::cutex_request_session_id_from_path(path).is_some()
}
fn user_avatar_shape(path: &str) -> bool {
    super::users_api::avatar_user(path).is_some()
}
fn own_device_shape(path: &str) -> bool {
    super::users_api::me_device_id(path).is_some()
}
fn workspace_read_shape(path: &str) -> bool {
    matches!(
        super::workspace::parse_route(path),
        Some(super::workspace::WorkspaceRoute::Scoped(_, route)) if route != super::workspace::ScopedRoute::Terminals
    )
}
fn attachment_shape(path: &str) -> bool {
    super::attachments::session_id_from_path(path).is_some()
}
fn client_close_shape(path: &str) -> bool {
    super::clients_api::close_shape(path)
}
fn client_closing_shape(path: &str) -> bool {
    super::clients_api::closing_shape(path)
}
fn project_read_shape(path: &str) -> bool {
    super::server::management_project_id_from_path(path).is_some()
}
fn project_events_shape(path: &str) -> bool {
    super::project_events::parse_route(path).is_some()
}
// r290 P1
fn artifact_read_shape(path: &str) -> bool {
    super::artifact_store::read_target("GET", path).is_some()
}

macro_rules! owner_prefixes {
    ($($prefix:literal),* $(,)?) => {
        &[$(Rule { methods: ANY, matcher: Matcher::Prefix($prefix), class: Class::OwnerOnly }),*]
    };
}

/// Ordered: the first matching rule wins. Scoped rules use the exact path
/// parsers of the handlers they guard; `OwnerOnly` prefix rules follow.
const SCOPED_RULES: &[Rule] = &[
    Rule { methods: ANY, matcher: Matcher::Shape(|path| super::scoped_mcp::parse_path(path).is_some()), class: Class::OwnerOnly },
    Rule { methods: ANY, matcher: Matcher::Shape(super::attention::is_path), class: Class::OwnerOnly },
    Rule { methods: ANY, matcher: Matcher::Shape(crate::owner_variables::api::is_path), class: Class::OwnerOnly },
    #[cfg(feature = "external-subagents")]
    Rule { methods: ANY, matcher: Matcher::Exact(super::external_subagents_api::PATH), class: Class::OwnerOnly },
    Rule { methods: ANY, matcher: Matcher::Shape(super::runtime_skills::is_path), class: Class::OwnerOnly },
    Rule { methods: ANY, matcher: Matcher::Exact(super::archive::batch::PATH), class: Class::OwnerOnly },
    Rule { methods: ANY, matcher: Matcher::Exact(super::archive::batch::account_cleanup::PATH), class: Class::OwnerOnly },
    Rule {methods:ANY,matcher:Matcher::Prefix("/v2/pairing/"),class:Class::OwnerOnly},
    Rule {methods:POST,matcher:Matcher::Exact("/v2/job-service/close-follow-up"),class:Class::OwnerOnly},
    Rule {methods:ANY,matcher:Matcher::Shape(super::feature_profiles::is_path),class:Class::OwnerOnly},
    Rule { methods: ANY, matcher: Matcher::Shape(|path| super::service_notifications::parse_route(path).is_some()), class: Class::OwnerOnly },
    Rule {methods:ANY,matcher:Matcher::Shape(super::text_rewrite::is_path),class:Class::OwnerOnly},
    Rule {methods:ANY,matcher:Matcher::Exact(crate::agent_bus::native_subagent::PROOF_PATH),class:Class::OwnerOnly},
    Rule { methods: GET_PUT_DELETE, matcher: Matcher::Shape(super::user_layout_api::is_path), class: Class::Scoped(Scoped::UserLayout) },
    Rule { methods: GET, matcher: Matcher::Exact("/v2/sessions/page"), class: Class::OwnerOnly },
    Rule { methods: GET, matcher: Matcher::Exact("/v2/sessions/changes"), class: Class::OwnerOnly },
    Rule { methods: ANY, matcher: Matcher::Shape(|path| super::delegations::parse_path(path).is_some()), class: Class::OwnerOnly },
    Rule { methods: GET, matcher: Matcher::Exact("/v2/relay-certificate"), class: Class::AnyPrincipal },
    Rule { methods: POST, matcher: Matcher::Exact("/v2/relay-certificate/renew"), class: Class::AnyPrincipal },
    Rule { methods: POST, matcher: Matcher::Exact("/v2/relay-enrollment"), class: Class::AnyPrincipal },
    Rule { methods: GET, matcher: Matcher::Prefix("/v2/relay-enrollment/"), class: Class::AnyPrincipal },
    Rule { methods: POST, matcher: Matcher::Exact(super::pairing::PAIR_PATH), class: Class::Public },
    Rule { methods: GET, matcher: Matcher::Exact("/v2/capabilities"), class: Class::HostRead },
    Rule { methods: GET, matcher: Matcher::Exact("/v2/host"), class: Class::HostRead },
    Rule { methods: GET, matcher: Matcher::Exact(super::project_workspace_root::PATH), class: Class::HostRead },
    Rule { methods: ANY, matcher: Matcher::Exact(super::project_workspace_root::PATH), class: Class::OwnerOnly },
    Rule { methods: GET, matcher: Matcher::Exact(super::identity_api::CHALLENGE_PATH), class: Class::AnyPrincipal },
    Rule { methods: POST, matcher: Matcher::Exact(super::identity_api::CLAIM_PATH), class: Class::AnyPrincipal },
    Rule { methods: GET, matcher: Matcher::Exact(super::session_search::PATH), class: Class::Scoped(Scoped::SessionSearch) },
    Rule { methods: GET, matcher: Matcher::Exact("/v2/sessions"), class: Class::Scoped(Scoped::SessionList) },
    Rule { methods: GET, matcher: Matcher::Shape(workspace_read_shape), class: Class::Scoped(Scoped::WorkspaceRead) },
    Rule { methods: POST, matcher: Matcher::Shape(attachment_shape), class: Class::Scoped(Scoped::AttachmentUpload) },
    Rule { methods: GET, matcher: Matcher::Shape(bootstrap_shape), class: Class::Scoped(Scoped::SessionBootstrap) },
    Rule { methods: GET, matcher: Matcher::Shape(history_shape), class: Class::Scoped(Scoped::SessionHistory) },
    Rule { methods: GET, matcher: Matcher::Shape(history_turn_shape), class: Class::Scoped(Scoped::SessionHistoryTurn) },
    Rule { methods: GET, matcher: Matcher::Shape(session_blob_shape), class: Class::Scoped(Scoped::SessionBlob) },
    Rule { methods: GET, matcher: Matcher::Shape(session_avatar_shape), class: Class::Scoped(Scoped::SessionAvatar) },
    Rule { methods: ANY, matcher: Matcher::Shape(session_avatar_shape), class: Class::OwnerOnly },
    Rule { methods: ANY, matcher: Matcher::Shape(super::fork_reminder::is_path), class: Class::OwnerOnly },
    Rule { methods: ANY, matcher: Matcher::Shape(super::profile_switch_groups::is_path), class: Class::OwnerOnly },
    Rule { methods: ANY, matcher: Matcher::Shape(|path| super::voice::session(path).is_some()), class: Class::OwnerOnly },
    // r290 P4
    Rule { methods: GET, matcher: Matcher::Shape(session_media_shape), class: Class::Scoped(Scoped::SessionMedia) },
    Rule { methods: GET, matcher: Matcher::Shape(attachment_read_shape), class: Class::Scoped(Scoped::AttachmentRead) },
    Rule { methods: GET, matcher: Matcher::Shape(server_requests_shape), class: Class::Scoped(Scoped::ServerRequests) },
    Rule { methods: GET, matcher: Matcher::Shape(session_read_shape), class: Class::Scoped(Scoped::SessionRead) },
    Rule { methods: POST, matcher: Matcher::Shape(native_shape), class: Class::Scoped(Scoped::NativeRequest) },
    Rule { methods: POST, matcher: Matcher::Shape(server_response_shape), class: Class::Scoped(Scoped::ServerResponse) },
    Rule { methods: POST, matcher: Matcher::Shape(cutex_request_shape), class: Class::Scoped(Scoped::CutexRequest) },
    Rule { methods: GET, matcher: Matcher::Exact("/v2/events"), class: Class::Scoped(Scoped::EventPage) },
    Rule { methods: GET, matcher: Matcher::Exact("/v2/events/stream"), class: Class::Scoped(Scoped::EventStream) },
    Rule { methods: GET, matcher: Matcher::Exact(super::summary::SUMMARY_PATH), class: Class::Scoped(Scoped::Summary) },
    Rule { methods: GET, matcher: Matcher::Exact(super::summary::SUMMARY_EVENTS_PATH), class: Class::Scoped(Scoped::SummaryEvents) },
    Rule { methods: GET, matcher: Matcher::Shape(|path| super::project_agendas::parse(path).is_some()), class: Class::Scoped(Scoped::ProjectAgenda) },
    Rule { methods: POST, matcher: Matcher::Shape(super::project_agendas::is_lookup), class: Class::Scoped(Scoped::ProjectAgenda) },
    Rule { methods: ANY, matcher: Matcher::Shape(|path| super::project_agendas::parse(path).is_some()), class: Class::OwnerOnly },
    Rule { methods: GET, matcher: Matcher::Shape(project_events_shape), class: Class::Scoped(Scoped::ProjectEvents) },
    Rule { methods: GET, matcher: Matcher::Exact("/v2/agent-management/projects"), class: Class::Scoped(Scoped::ProjectList) },
    Rule { methods: GET, matcher: Matcher::Exact(super::project_icon_pictures::PATH), class: Class::Scoped(Scoped::ProjectIconPicture) },
    // r290 P1: artifacts of visible projects / agents, read-only.
    Rule { methods: GET, matcher: Matcher::Shape(artifact_read_shape), class: Class::Scoped(Scoped::ArtifactRead) },
    Rule { methods: GET, matcher: Matcher::Shape(project_read_shape), class: Class::Scoped(Scoped::ProjectRead) },
    Rule { methods: GET, matcher: Matcher::Exact(super::asks::ASKS_PATH), class: Class::Scoped(Scoped::AskList) },
    Rule { methods: GET, matcher: Matcher::Shape(ask_read_shape), class: Class::Scoped(Scoped::AskRead) },
    Rule { methods: GET, matcher: Matcher::Shape(ask_answer_shape), class: Class::Scoped(Scoped::AskAnswer) },
    Rule { methods: GET_PATCH, matcher: Matcher::Exact(super::users_api::ME), class: Class::Scoped(Scoped::SelfProfile) },
    Rule { methods: GET, matcher: Matcher::Shape(user_avatar_shape), class: Class::Scoped(Scoped::UserAvatar) },
    // user-home: the handler answers for "me" only.
    Rule { methods: GET_PUT, matcher: Matcher::Exact(super::users_api::ME_HOME), class: Class::Scoped(Scoped::UserHome) },
    Rule { methods: GET_PUT_DELETE, matcher: Matcher::Exact(super::users_api::ME_HOME_COVER), class: Class::Scoped(Scoped::UserHome) },
    // user-own-devices: the handler lists / revokes only tokens bound to the
    // caller's user and refuses a pending device (403 user_pending).
    Rule { methods: GET, matcher: Matcher::Exact(super::users_api::ME_DEVICES), class: Class::AnyPrincipal },
    Rule { methods: DELETE, matcher: Matcher::Shape(own_device_shape), class: Class::AnyPrincipal },
    // client-remote-close: every desktop reports its presence and its own
    // close outcome (pending and narrowed devices included); the handler
    // lists only what the caller may see and refuses close requests of
    // pending devices, narrowed scopes and other users (403
    // client_close_forbidden). Device scope: Read here, `full` checked by
    // the handler.
    Rule { methods: POST, matcher: Matcher::Exact(super::clients_api::PRESENCE_PATH), class: Class::AnyPrincipal },
    Rule { methods: GET, matcher: Matcher::Exact(super::clients_api::CLIENTS_PATH), class: Class::AnyPrincipal },
    Rule { methods: POST, matcher: Matcher::Shape(client_close_shape), class: Class::AnyPrincipal },
    Rule { methods: POST, matcher: Matcher::Shape(client_closing_shape), class: Class::AnyPrincipal },
    Rule { methods: ANY, matcher: Matcher::Shape(super::file_data::is_path), class: Class::OwnerOnly },
];

/// Every other route family: owner only (explicitly listed so the
/// enumeration test proves each one was considered).
const OWNER_RULES: &[Rule] = owner_prefixes![
    // r290 P6
    "/v2/board",
    // r290 P10 (A1): receipt lookups and settlements belong to the owner.
    "/v2/project-actions",
    "/v2/schedules", // r290 P5 schedules: owner-only configuration and history.
    "/v2/personal-assistants",
    "/v2/browser-identities",
    "/v2/admission", "/v2/agent-bus", "/v2/agent-management", "/v2/agents/", "/v2/alarms", "/v2/antigravity", "/v2/approval-rules", "/v2/approvals",
    "/v2/artifact-store", "/v2/artifacts", "/v2/asks", "/v2/browser", "/v2/capabilities",
    "/v2/claude", "/v2/client-tokens", "/v2/clients", "/v2/codex", "/v2/components", "/v2/director-rotations",
    "/v2/diagnostics", "/v2/documents", "/v2/events", "/v2/experimental", "/v2/fs", "/v2/health", "/v2/host", "/v2/human", "/v2/identity",
    "/v2/inbound-mail", "/v2/items", "/v2/job-service", "/v2/kimi", "/v2/nci-verification", "/v2/notes",
    "/v2/notification-levels", "/v2/notifications", "/v2/owner-notifications", "/v2/owner-pins", "/v2/pair",
    "/v2/pan", "/v2/peers", "/v2/profile-auto-pick", "/v2/profile-imports", "/v2/profile-link", "/v2/profile-presets", "/v2/profiles", "/v2/projects",
    "/v2/profile-quota-alerts",
    "/v2/model-overload-retry", "/v2/quota-auto-continue", "/v2/quota-guard", "/v2/record-archive", "/v2/release", "/v2/runtime-packages", "/v2/safety-checks",
    "/v2/runtimes", "/v2/services", "/v2/sessions", "/v2/settings", "/v2/side-chats",
    "/v2/storage", "/v2/summary", "/v2/task-files/read", "/v2/task-service", "/v2/tasks", "/v2/terminals", "/v2/test", "/v2/upgrade", "/v2/usage",
    "/v2/user-instructions", "/v2/users", "/v2/workflows",
    "/v2/relay", "/v2/service-relay", "/v2/relay-certificate", "/v2/relay-enrollment",
];

fn rule_matches(rule: &Rule, method: &str, path: &str) -> bool {
    (rule.methods.is_empty() || rule.methods.contains(&method))
        && match rule.matcher {
            Matcher::Exact(exact) => path == exact,
            Matcher::Prefix(prefix) => path.starts_with(prefix),
            Matcher::Shape(shape) => shape(path),
        }
}

/// The explicit class of a route, `None` when no rule covers it (treated as
/// `OwnerOnly`).
pub fn classify(method: &str, path: &str) -> Option<Class> {
    if super::project_profile_scope::project(path).is_some() {
        return Some(Class::OwnerOnly);
    }
    if super::chat_bubbles::matches(path) {
        return Some(Class::AnyPrincipal);
    }
    if super::mention_grants::matches(path)
        || super::personal_assistants::contacts_project(path).is_some()
        || path == super::project_batch::PATH
        || super::managed_worktrees::ownership::matches(path)
        || path == crate::personal_assistants::project_activity::LOCAL_PATH
        || path == crate::personal_assistants::runtime_policy::OBSERVATION_PATH
    {
        return Some(Class::OwnerOnly);
    }
    if path == "/v2" {
        return Some(Class::OwnerOnly);
    }
    // r290 P1: raw reads of an artifact are scoped (ArtifactRead).
    if matches!(method, "GET" | "HEAD") && super::artifact_store::raw::is_path(path) {
        return Some(if super::artifact_store::read_target(method, path).is_some() {
            Class::Scoped(Scoped::ArtifactRead)
        } else {
            Class::OwnerOnly
        });
    }
    SCOPED_RULES
        .iter()
        .chain(OWNER_RULES)
        .find(|rule| rule_matches(rule, method, path))
        .map(|rule| rule.class)
}

// ------------------------------------------------------------ method tables

/// Native methods a non-owner may forward: reads need the grant, the rest
/// also `send`. Everything else (settings, compaction, review, thread
/// renames, `turn/start` / `turn/steer` with their cwd / sandbox / model
/// overrides) is the owner's.
pub const NATIVE_READ: &[&str] = &[
    "thread/read",
    "thread/turns/list",
    "thread/items/list",
    "thread/goal/get",
    "thread/searchOccurrences",
    "claude/model/status",
];
pub const NATIVE_SEND: &[&str] = &["turn/interrupt"];

pub const CUTEX_READ: &[&str] = &[
    "cutex/session/get",
    "cutex/session/groups/get",
    "cutex/focus/get",
    "cutex/userInput/queue/list",
    "cutex/input/get",
    "cutex/input/list",
];
pub const CUTEX_SEND: &[&str] = &[
    "cutex/userInput/submit",
    "cutex/userInput/queue/move",
    "cutex/userInput/queue/steer",
    "cutex/userInput/queue/yield",
    "cutex/userInput/queue/update",
    "cutex/userInput/queue/merge",
    "cutex/userInput/queue/remove",
    "cutex/userInput/queue/flush",
    "cutex/turn/stop",
];

/// Delegation commands a sending user may run on asks / questions that
/// involve its visible agents (P2 access): the ask (or the question's ask)
/// must be visible to the user ([`ask_visible`]) and one of its ends must be
/// the session of the request path. `cutex/ask/create` (an ask in the
/// owner's name) and the session-wide `cutex/asks/pause|resume` stay the
/// owner's.
pub const CUTEX_ASK: &[&str] = &[
    "cutex/ask/stop",
    "cutex/ask/close",
    "cutex/ask/retry",
    "cutex/ask/respond",
    "cutex/ask/resume",
    "cutex/ask/reopen",
];

#[derive(Debug, PartialEq, Eq)]
enum Need {
    Read,
    Send,
    /// `send` plus the ask relevance check.
    Ask,
    Owner,
}

fn native_need(method: &str) -> Need {
    if NATIVE_READ.contains(&method) {
        Need::Read
    } else if NATIVE_SEND.contains(&method) {
        Need::Send
    } else {
        Need::Owner
    }
}

fn cutex_need(method: &str) -> Need {
    if CUTEX_READ.contains(&method) {
        Need::Read
    } else if CUTEX_SEND.contains(&method) {
        Need::Send
    } else if CUTEX_ASK.contains(&method) {
        Need::Ask
    } else {
        Need::Owner
    }
}

/// Why a non-owner's input items are refused.
#[derive(Debug, PartialEq, Eq)]
enum InputRefusal {
    /// Anything but `text` and `localImage` (remote `image` URLs, skills,
    /// mentions with host paths, malformed input).
    Type,
    /// A `localImage` that is not an attachment this token uploaded to this
    /// session through `POST /v2/sessions/{id}/attachments`.
    NotOwnAttachment,
}

/// Non-owner input: `text`, and `localImage` only for an attachment the
/// same token uploaded to the same session (never an arbitrary host path:
/// the agent would read it). `uploaded` answers that for a path.
fn check_input(params: &Value, uploaded: impl Fn(&str) -> bool) -> Result<(), InputRefusal> {
    let items = match params.get("input") {
        None => return Ok(()),
        Some(Value::Array(items)) => items,
        Some(_) => return Err(InputRefusal::Type),
    };
    for item in items {
        match item.get("type").and_then(Value::as_str) {
            Some("text") => {}
            Some("localImage") => {
                let path = item.get("path").and_then(Value::as_str).unwrap_or("");
                if !uploaded(path) {
                    return Err(InputRefusal::NotOwnAttachment);
                }
            }
            _ => return Err(InputRefusal::Type),
        }
    }
    Ok(())
}

/// `check_input` against the attachment store for the current request's
/// client token.
fn check_input_for(params: &Value, cutex_session_id: &str) -> Result<(), InputRefusal> {
    let token = crate::management::listeners::current_client_token().map(|token| token.token_id);
    check_input(params, |path| {
        token
            .as_deref()
            .is_some_and(|token| super::attachments::uploaded_by(cutex_session_id, token, path))
    })
}

// ------------------------------------------------------------------- gate

pub enum Gate {
    /// Let the ordinary handler answer.
    Continue,
    /// The gate answered.
    Handled(anyhow::Result<()>),
}

fn deny(stream: &mut TcpStream, code: &str, message: &str, details: Value) -> Gate {
    Gate::Handled(write_v2_error(stream, 403, "Forbidden", code, message, false, details))
}

fn session_not_found(stream: &mut TcpStream, id: &str) -> Gate {
    Gate::Handled(write_v2_error(
        stream,
        404,
        "Not Found",
        "session_not_found",
        "the owner-visible cutex session does not exist on this host",
        false,
        json!({ "cutexSessionId": id }),
    ))
}

fn not_found(stream: &mut TcpStream, code: &str) -> Gate {
    Gate::Handled(write_v2_error(stream, 404, "Not Found", code, "not found", false, json!({})))
}

fn owner_required(stream: &mut TcpStream) -> Gate {
    deny(stream, "owner_required", "this route is the host owner's", json!({}))
}

/// The gate for every Management request of a non-owner principal.
pub fn gate(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    principal: &Principal,
    context: ManagementRequestContext,
) -> Gate {
    let path = request.path.split('?').next().unwrap_or(&request.path);
    if super::file_data::is_read(&request.method,path) {
        // The resource handler checks both current session visibility and
        // the exact per-device lease. No generic owner dispatch follows it.
        return Gate::Continue;
    }
    let class = classify(&request.method, path).unwrap_or(Class::OwnerOnly);
    if !matches!(principal, Principal::Owner) && super::owner_images::received_image_path(path).is_some() {
        return not_found(stream, "image_not_found");
    }
    match class {
        Class::Public | Class::AnyPrincipal => return Gate::Continue,
        Class::HostRead => return Gate::Handled(write_host_read(stream, path, principal)),
        _ => {}
    }
    let grant = match principal {
        Principal::Owner => return Gate::Continue,
        Principal::Pending => {
            return deny(
                stream,
                if super::user_layout_api::is_path(path) { "user_pending" } else { "access_pending" },
                "this device is waiting for the host owner to assign it to a user",
                json!({}),
            )
        }
        Principal::User { grant, .. } => grant,
    };
    let Class::Scoped(scoped) = class else {
        return owner_required(stream);
    };
    let scope = match Scope::load(grant) {
        Ok(scope) => scope,
        Err(error) => {
            eprintln!("user scope unavailable: {error:#}");
            return Gate::Handled(write_v2_error(
                stream, 503, "Service Unavailable", "users_unavailable",
                "the user's scope could not be loaded", true, json!({}),
            ));
        }
    };
    match scoped_gate(stream, request, path, scoped, &scope, context) {
        Ok(gate) => gate,
        Err(error) => Gate::Handled(Err(error)),
    }
}

fn scoped_gate(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    path: &str,
    scoped: Scoped,
    scope: &Scope,
    context: ManagementRequestContext,
) -> anyhow::Result<Gate> {
    use super::server as srv;
    // r290 P1: the names a decision below reads, decoded as the handlers
    // decode them; a repeated one is ambiguous and refused.
    let decoded: Vec<(String, String)> = request.path.split_once('?')
        .map(|(_, query)| url::form_urlencoded::parse(query.as_bytes()).map(|(k, v)| (k.into_owned(), v.into_owned())).collect())
        .unwrap_or_default();
    if let Some(name) = GATE_QUERY_NAMES.iter().find(|name| decoded.iter().filter(|(key, _)| key == *name).count() > 1) {
        return Ok(Gate::Handled(write_v2_error(stream, 400, "Bad Request", "invalid_request",
            &format!("query parameter {name} must not be repeated"), false, json!({}))));
    }
    let query = |key: &str| decoded.iter().find(|(name, _)| name == key).map(|(_, value)| value.clone());
    let session_gate = |stream: &mut TcpStream, id: &str| -> Option<Gate> {
        (!scope.sees_session(id)).then(|| session_not_found(stream, id))
    };
    Ok(match scoped {
        Scoped::SessionSearch => Gate::Handled(super::session_search::handle(stream, request, context, Some(scope))),
        Scoped::SessionList => {
            if query("includeHidden").is_some_and(|v| v != "false")
                || query("lifecycle").is_some_and(|v| v != "active")
            {
                return Ok(owner_required(stream));
            }
            let repository = super::repository::management_v2_repository()?;
            srv::materialize_active_stream_reset(repository, context)?;
            let registry = (context.load_registry)()?;
            let mut resource = super::session::session_list_resource_with_hidden(
                &registry,
                context.load_runtime_status,
                repository,
                false,
            )?;
            retain_array(&mut resource, "sessions", |item| {
                item["cutexSessionId"].as_str().is_some_and(|id| scope.sees_session(id))
            });
            super::session_avatars::project_list(&mut resource, super::session_avatars::accepts_pictures(request));
            Gate::Handled(super::session_avatars::write_resource(stream, &resource))
        }
        Scoped::SessionAvatar => {
            let id = super::session_avatars::parse_path(path).unwrap_or_default();
            session_gate(stream, &id).unwrap_or(Gate::Continue)
        }
        Scoped::SessionRead => {
            let id = srv::session_id_from_path(path).unwrap_or_default();
            if query("lifecycle").is_some_and(|v| v != "active") {
                return Ok(owner_required(stream));
            }
            session_gate(stream, &id).unwrap_or(Gate::Continue)
        }
        Scoped::SessionBootstrap => {
            let id = srv::bootstrap_session_id_from_path(path).unwrap_or_default();
            session_gate(stream, &id).unwrap_or(Gate::Continue)
        }
        Scoped::SessionHistory => {
            let id = srv::history_session_id_from_path(path)
                .or_else(|| super::agent_bus_state::history::parse_path(path))
                .or_else(|| super::interaction_history::session_id_from_path(path))
                .unwrap_or_default();
            session_gate(stream, &id).unwrap_or(Gate::Continue)
        }
        Scoped::SessionHistoryTurn => {
            let (id, _) = srv::history_turn_path(path).unwrap_or_default();
            session_gate(stream, &id).unwrap_or(Gate::Continue)
        }
        Scoped::SessionBlob => {
            let (id,_) = super::event_blobs::parse_path(path).unwrap_or_default();
            session_gate(stream,&id).unwrap_or(Gate::Continue)
        }
        // r290 P4
        Scoped::SessionMedia => {
            let (id, _) = super::media_refs::parse_path(path).unwrap_or_default();
            session_gate(stream, &id).unwrap_or(Gate::Continue)
        }
        Scoped::AttachmentRead => {
            let (id, _) = super::attachments::read_path(path).unwrap_or_default();
            session_gate(stream, &id).unwrap_or(Gate::Continue)
        }
        Scoped::ServerRequests => {
            let id = super::server_requests::session_id_from_path(path).unwrap_or_default();
            session_gate(stream, &id).unwrap_or(Gate::Continue)
        }
        Scoped::NativeRequest => {
            let id = srv::native_request_session_id_from_path(path).unwrap_or_default();
            if let Some(gate) = session_gate(stream, &id) {
                return Ok(gate);
            }
            let body: Value = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
            let method = body.pointer("/native/message/method").and_then(Value::as_str).unwrap_or("");
            match native_need(method) {
                Need::Read => Gate::Continue,
                Need::Send if scope.may_send(&id) => Gate::Continue,
                Need::Send => send_not_granted(stream),
                Need::Owner | Need::Ask => deny(stream, "owner_required", "this native method is the host owner's", json!({ "method": method })),
            }
        }
        Scoped::ServerResponse => {
            let id = srv::server_response_session_id_from_path(path).unwrap_or_default();
            if let Some(gate) = session_gate(stream, &id) {
                return Ok(gate);
            }
            if !scope.may_send(&id) {
                return Ok(send_not_granted(stream));
            }
            // Owner decision 2026-12-24: a sender answers questions and single
            // command / file-change approvals; lasting rules and permission
            // requests are the owner's (with a full device).
            let body: Value = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
            let method = server_request_method(request)(&id, &native_response_id(&body));
            match server_response_need(method.as_deref(), &body) {
                ScopeNeed::Full => deny(
                    stream,
                    "owner_required",
                    "only the host owner answers this request this way (lasting rules, permission requests)",
                    json!({ "method": method }),
                ),
                ScopeNeed::Chat | ScopeNeed::Read => Gate::Continue,
            }
        }
        Scoped::CutexRequest => {
            let id = srv::cutex_request_session_id_from_path(path).unwrap_or_default();
            if let Some(gate) = session_gate(stream, &id) {
                return Ok(gate);
            }
            let body: Value = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
            let method = body["method"].as_str().unwrap_or("");
            // Joining an active delegation is reserved to the host owner;
            // ordinary send grants never confer authority over its ask lease.
            // Owner principals already bypass this non-owner gate above.
            if matches!(method, "cutex/userInput/submit" | "cutex/userInput/queue/steer")
                && body["params"].as_object().is_some_and(|params| params.contains_key("joinDelegation"))
            {
                return Ok(owner_required(stream));
            }
            match cutex_need(method) {
                Need::Read => Gate::Continue,
                Need::Send | Need::Ask if !scope.may_send(&id) => send_not_granted(stream),
                Need::Send => match check_input_for(&body["params"], &id) {
                    Ok(()) => Gate::Continue,
                    Err(InputRefusal::Type) => deny(
                        stream,
                        "input_type_not_allowed",
                        "only text and own attachment (localImage) input is allowed for this user",
                        json!({}),
                    ),
                    Err(InputRefusal::NotOwnAttachment) => deny(
                        stream,
                        "attachment_not_owned",
                        "localImage must be an attachment this device uploaded to this session",
                        json!({}),
                    ),
                },
                Need::Ask => {
                    let inputs:Vec<&str>=["askId","questionId"].iter().filter_map(|key|body["params"][*key].as_str()).collect();
                    let state = crate::asks::store::AskStore::open_default()?.lookup_snapshot(&inputs)?;
                    match ask_command_target(&state, method, &body["params"], &id, scope) {
                        AskTarget::Allowed => Gate::Continue,
                        AskTarget::Invalid => Gate::Continue, // the handler answers invalid_arguments
                        AskTarget::Hidden(code) => not_found(stream, code),
                    }
                }
                Need::Owner => deny(stream, "owner_required", "this cutex method is the host owner's", json!({ "method": method })),
            }
        }
        Scoped::WorkspaceRead => {
            use super::workspace::{parse_route, ScopeKind, WorkspaceRoute};
            let Some(WorkspaceRoute::Scoped(workspace, _)) = parse_route(path) else {
                return Ok(owner_required(stream));
            };
            match workspace.kind {
                ScopeKind::Session => session_gate(stream, &workspace.id).unwrap_or(Gate::Continue),
                ScopeKind::Project if scope.sees_project(&workspace.id) => Gate::Continue,
                ScopeKind::Project => not_found(stream, "project_not_found"),
            }
        }
        Scoped::AttachmentUpload => {
            let id = super::attachments::session_id_from_path(path).unwrap_or_default();
            if let Some(gate) = session_gate(stream, &id) {
                return Ok(gate);
            }
            if scope.may_send(&id) { Gate::Continue } else { send_not_granted(stream) }
        }
        // r290 P1
        Scoped::ArtifactRead => {
            use super::artifact_store::{read_target, ReadTarget};
            let visible = |artifact_scope: &crate::artifacts::Scope| match artifact_scope.kind.as_str() {
                "project" => scope.sees_project(&artifact_scope.id),
                "session" => scope.sees_session(&artifact_scope.id),
                _ => false,
            };
            match read_target(&request.method, path) {
                None => owner_required(stream),
                Some(ReadTarget::List) => {
                    // r290 P1: the handler's own parser (decoded, no repeated
                    // names; its 400 is written below), and the list always
                    // runs restricted to the grant, never as the owner's.
                    let params = super::artifact_store::query_params(request.path.split_once('?').map_or("", |(_, q)| q))
                        .unwrap_or_default();
                    let hidden = ["project", "session", "forSession"].into_iter()
                        .filter_map(|key| params.get(key).map(|value| (key, value.trim())).filter(|(_, v)| !v.is_empty()))
                        .find(|(key, value)| match *key {
                            "project" => !scope.sees_project(value),
                            _ => !scope.sees_session(value),
                        });
                    match hidden {
                        Some(("project", _)) => not_found(stream, "project_not_found"),
                        Some((_, id)) => session_not_found(stream, id),
                        None => {
                            let mut allowed: Vec<crate::artifacts::Scope> =
                                scope.projects().iter().map(crate::artifacts::Scope::project).collect();
                            allowed.extend(scope.sessions().iter().map(crate::artifacts::Scope::session));
                            allowed.sort_by(|a, b| (&a.kind, &a.id).cmp(&(&b.kind, &b.id)));
                            Gate::Handled(super::artifact_store::write_list_within(stream, request, allowed))
                        }
                    }
                }
                Some(ReadTarget::Artifact(id)) => match super::artifact_store::artifact_scope(&id)? {
                    Some(artifact_scope) if visible(&artifact_scope) => Gate::Continue,
                    _ => not_found(stream, "artifact_not_found"),
                },
            }
        }
        Scoped::EventPage => {
            let query = match srv::replay_query(request, false) {
                Ok(query) => query,
                Err(error) => return Ok(Gate::Handled(srv::write_replay_error(stream, error))),
            };
            if let Some(id) = query.cutex_session_id.as_deref().filter(|id| *id != HOST_EVENTS) {
                if let Some(gate) = session_gate(stream, id) {
                    return Ok(gate);
                }
            }
            let repository = super::repository::management_v2_repository()?;
            srv::materialize_active_stream_reset(repository, context)?;
            let user = current_user_id();
            match repository.page(query) {
                Ok(page) => {
                    let mut value = serde_json::to_value(page)?;
                    let asks = AskVisibility::default();
                    retain_array(&mut value, "events", |event| event_visible_json(event, scope, &asks, user.as_deref()));
                    Gate::Handled(write_json_response(stream, 200, "OK", &value))
                }
                Err(error) => Gate::Handled(srv::write_replay_error(stream, error)),
            }
        }
        Scoped::EventStream => {
            let query = match srv::replay_query(request, true) {
                Ok(query) => query,
                Err(error) => return Ok(Gate::Handled(srv::write_replay_error(stream, error))),
            };
            if let Some(id) = query.cutex_session_id.as_deref().filter(|id| *id != HOST_EVENTS) {
                if let Some(gate) = session_gate(stream, id) {
                    return Ok(gate);
                }
            }
            let repository = super::repository::management_v2_repository()?;
            srv::materialize_active_stream_reset(repository, context)?;
            let user = current_user_id();
            let mut subscription = match repository.page_and_subscribe(query.clone(), srv::SSE_SUBSCRIBER_CAPACITY) {
                Ok(subscription) => subscription,
                Err(error) => return Ok(Gate::Handled(srv::write_replay_error(stream, error))),
            };
            if srv::enable_live_deltas(repository, request, &query, &mut subscription).is_err() {
                return Ok(Gate::Handled(srv::write_live_capacity_error(stream)));
            }
            srv::write_sse_headers(stream)?;
            let grant = scope.grant.clone();
            let asks = AskVisibility::default();
            let live_grant = grant.clone();
            let mut live_visible = move |session: &str| {
                !session.is_empty() && session != HOST_EVENTS && Scope::cached(&live_grant).sees_session(session)
            };
            let mut visible = move |event: &super::model::EventEnvelope| {
                // Re-evaluated every few seconds (cached): agents join and
                // leave projects while the stream is open.
                let scope = Scope::cached(&grant);
                event_visible(event, &scope, &asks, user.as_deref())
            };
            let watch = crate::management::listeners::RevocationWatch::for_stream(stream)?;
            Gate::Handled(srv::stream_events_filtered(
                stream,
                subscription,
                &query,
                watch,
                &mut visible,
                &mut live_visible,
            ))
        }
        Scoped::Summary => {
            let repository = super::repository::management_v2_repository()?;
            srv::materialize_active_stream_reset(repository, context)?;
            let mut value = super::summary::summary_resource_with_table(context, repository, super::project_table::enabled(&request.path))?;
            filter_summary(&mut value, scope);
            Gate::Handled(write_json_response(stream, 200, "OK", &value))
        }
        Scoped::SummaryEvents => {
            let grant = scope.grant.clone();
            let mut visible = move |event: &super::summary::JournalEvent| {
                summary_event_visible(&event.name, &event.data, &Scope::cached(&grant))
            };
            Gate::Handled(super::summary::handle_events_filtered(stream, request, &mut visible))
        }
        Scoped::ProjectAgenda => {
            if super::project_agendas::parse(path).is_some_and(|route| scope.sees_project(route.project.as_str())) {
                Gate::Continue
            } else {
                not_found(stream, "project_not_found")
            }
        }
        Scoped::ProjectEvents => {
            let Some(route) = super::project_events::parse_route(path) else {
                return Ok(not_found(stream, "project_not_found"));
            };
            if !scope.sees_project(route.project_id()) {
                return Ok(not_found(stream, "project_not_found"));
            }
            let grant = scope.grant.clone();
            if let super::project_events::Route::Background(project) = &route {
                let mut sees = |session: &str| scope.sees_session(session);
                return Ok(Gate::Handled(super::project_events::handle_background(stream, context, project, &mut sees, false)));
            }
            let asks = AskVisibility::default();
            let mut visible = move |row: &super::project_events::ProjectEvent| {
                // Re-evaluated (cached) while a stream is open: agents join
                // and leave projects.
                project_event_visible(row, &Scope::cached(&grant), &asks)
            };
            Gate::Handled(super::project_events::handle(stream, request, &route, &mut visible))
        }
        Scoped::ProjectList => {
            let principal = crate::management::control_plane::HumanManagementPrincipal::authenticated();
            match (context.list_management_projects)(&principal) {
                Ok(response) => {
                    let mut value = serde_json::to_value(response)?;
                    if super::project_table::enabled(&request.path) { super::project_table::enrich_collection(&mut value, context.load_runtime_status); }
                    filter_projects(&mut value, scope);
                    Gate::Handled(write_json_response(stream, 200, "OK", &value))
                }
                // The ordinary handler answers the owner's unfiltered collection.
                // A transient failure here must never fall through to it.
                Err(_) => Gate::Handled(write_v2_error(stream, 503, "Service Unavailable",
                    "projects_unavailable", "the filtered project collection could not be read",
                    true, json!({}))),
            }
        }
        Scoped::ProjectRead => {
            let id = srv::management_project_id_from_path(path)
                .map(|id| id.as_str().to_string())
                .unwrap_or_default();
            if scope.sees_project(&id) { Gate::Continue } else { not_found(stream, "project_not_found") }
        }
        Scoped::ProjectIconPicture => {
            match super::project_icon_pictures::query(&request.path) {
                Some((id, _)) if !scope.sees_project(id.as_str()) => {
                    not_found(stream, "project_icon_picture_not_found")
                }
                _ => Gate::Continue,
            }
        }
        Scoped::AskList => {
            // Cleanup keyset cursors describe the host-wide owner collection.
            // Scoped visibility filtering after an owner page would skip rows.
            if query("updatedBefore").is_some() || query("cursor").is_some() {
                return Ok(Gate::Handled(srv::write_v2_error(stream, 403, "Forbidden",
                    "forbidden", "cleanup pagination requires the owner credential", false, json!({}))));
            }
            let store = crate::asks::store::AskStore::open_default()?;
            match super::asks::short_id_route(&store, &request.path, |ask| ask_record_visible(ask, scope)) {
                Ok(Some(value)) => return Ok(Gate::Handled(write_json_response(stream, 200, "OK", &value))),
                Err(error) => return Ok(Gate::Handled(write_v2_error(stream, error.status,
                    super::server::http_reason_for(error.status), error.code, &error.message,
                    error.status >= 500, json!({})))),
                Ok(None) => {}
            }
            // Filter the newest asks the owner could list, then apply the limit.
            let limit = query("limit").and_then(|v| v.parse::<usize>().ok()).filter(|l| (1..=super::asks::MAX_LIMIT).contains(l)).unwrap_or(super::asks::DEFAULT_LIMIT);
            let full = rewrite_query(&request.path, "limit", &super::asks::MAX_LIMIT.to_string());
            let visibility = crate::asks::collection_window::Visibility { sessions: scope.sessions(), limit };
            match super::asks::scoped_collection(&store, &full, visibility) {
                Ok(value) => Gate::Handled(write_json_response(stream, 200, "OK", &value)),
                Err(error) => Gate::Handled(write_v2_error(stream, error.status,
                    super::server::http_reason_for(error.status), error.code, &error.message,
                    error.status >= 500, json!({}))),
            }
        }
        // The handler answers for "me" only and checks who may see whom.
        Scoped::SelfProfile | Scoped::UserAvatar | Scoped::UserHome | Scoped::UserLayout => Gate::Continue,
        Scoped::AskRead | Scoped::AskAnswer => {
            let id = match super::asks::parse_path(path) {
                Some(super::asks::Route::Ask(id) | super::asks::Route::Answer(id)) => id,
                _ => String::new(),
            };
            let ask = crate::asks::store::AskStore::open_default()?.overview_ask(&id)?;
            if ask.as_ref().is_some_and(|a| ask_record_visible(a, scope)) { Gate::Continue } else { not_found(stream, "ask_not_found") }
        }
    })
}

// ------------------------------------------------------------ device scope

/// What a device scope needs for a request (device-scope).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScopeNeed {
    /// GET routes, event streams, read-only native / cutex methods, the
    /// device's own identity claim, signing itself out.
    Read,
    /// Talking to agents: input, queue, interrupt / stop, attachments,
    /// answering an agent's question (native `item/tool/requestUserInput`,
    /// `mcpServer/elicitation/request`, `cutex/ask/respond`), approving or
    /// declining one command or file change in a session; editing the
    /// caller's own home page (user-home).
    Chat,
    /// Everything else: other approvals (permission requests, lasting allow
    /// rules, owner approvals), settings, profiles, users, devices,
    /// peers, pairing codes, agent create / archive, runtime operations,
    /// terminals input, every other write.
    Full,
}

/// Cutex methods a `chat` device may use beyond [`CUTEX_READ`]: the
/// ordinary send methods plus answering an agent's question.
pub const CUTEX_CHAT: &[&str] = &["cutex/ask/respond"];

/// Native server requests that are questions, not approvals: a `chat`
/// device may answer them.
pub const NATIVE_QUESTIONS: &[&str] = &["item/tool/requestUserInput", "mcpServer/elicitation/request"];

/// Approvals of one command or file change in a session (every runtime raises
/// these two). Owner decision 2026-12-24 (audit56-1b F4): a `chat` device may
/// answer them, and so may a user with send rights who is not the owner.
pub const NATIVE_SESSION_APPROVALS: &[&str] = &["item/commandExecution/requestApproval", "item/fileChange/requestApproval"];

/// Decisions on a [`NATIVE_SESSION_APPROVALS`] request that a `chat` device may
/// send, like a sender who is not the owner. Object decisions
/// (`acceptWithExecpolicyAmendment`, `acceptWithClaudeRules`,
/// `applyNetworkPolicyAmendment`, …) add lasting allow rules, an approval policy
/// change that stays the owner's with a `full` device.
const CHAT_APPROVAL_DECISIONS: &[&str] = &["accept", "acceptForSession", "decline", "cancel"];

/// A server response answering a session approval with a decision a `chat`
/// device may make: a result holding only `decision`, one of
/// [`CHAT_APPROVAL_DECISIONS`], or a JSON-RPC error. Any other result key
/// (`permissions`, …) could grant more than the decision, so it needs `full`.
fn chat_approval_answer(body: &Value) -> bool {
    let Some(message) = body.pointer("/native/message") else { return false };
    let Some(result) = message.get("result") else {
        return message.get("error").is_some_and(Value::is_object);
    };
    result.as_object().is_some_and(|result| {
        result.len() == 1
            && result
                .get("decision")
                .and_then(Value::as_str)
                .is_some_and(|decision| CHAT_APPROVAL_DECISIONS.contains(&decision))
    })
}

/// The id of the native request a server response body answers.
fn native_response_id(body: &Value) -> Value {
    body.pointer("/native/message/id").cloned().unwrap_or(Value::Null)
}

/// What answering the native server request `method` (`None` = unknown) with
/// `body` needs: `Chat` for a question or a single command / file-change
/// decision ([`chat_approval_answer`]), else `Full`. The same line splits
/// narrowed devices (scope) and senders who are not the owner (user gate).
fn server_response_need(method: Option<&str>, body: &Value) -> ScopeNeed {
    match method {
        Some(method) if NATIVE_QUESTIONS.contains(&method) => ScopeNeed::Chat,
        Some(method) if NATIVE_SESSION_APPROVALS.contains(&method) && chat_approval_answer(body) => ScopeNeed::Chat,
        _ => ScopeNeed::Full,
    }
}

/// The scope a request needs. `pending_method` answers the method of the
/// pending native server request a server response answers, in the runtime
/// generation it names (`None` = unknown: treated as an approval).
pub fn scope_need(
    method: &str,
    path: &str,
    body: &Value,
    current_token: Option<&str>,
    pending_method: impl Fn(&str, &Value) -> Option<String>,
) -> ScopeNeed {
    use super::server as srv;
    if super::chat_bubbles::matches(path) {
        return match method {
            "GET" | "HEAD" => ScopeNeed::Read,
            "PATCH" if super::chat_bubbles::own_appearance(path) => ScopeNeed::Chat,
            _ => ScopeNeed::Full,
        };
    }
    if method == "POST" && super::project_agendas::is_lookup(path) { return ScopeNeed::Read; }
    if super::file_data::is_read(method,path) {
        return ScopeNeed::Read;
    }
    if path == super::profile_link::SECRET_PATH || super::attention::is_path(path) {
        return ScopeNeed::Full;
    }
    match classify(method, path) {
        Some(Class::Public | Class::HostRead) => return ScopeNeed::Read,
        // Its own identity (challenge / claim) and its own device list.
        Some(Class::AnyPrincipal) if method != "DELETE" => return ScopeNeed::Read,
        _ => {}
    }
    if method == "GET" || method == "HEAD" {
        return ScopeNeed::Read;
    }
    // user-home: the own home page is a personal setting, not the host's.
    if super::users_api::is_home_path(path) || super::user_layout_api::is_path(path) {
        return ScopeNeed::Chat;
    }
    if method == "DELETE" {
        // Signing itself out (revoking the current token) stays possible.
        let own = super::users_api::me_device_id(path);
        return if own.is_some() && own == current_token { ScopeNeed::Read } else { ScopeNeed::Full };
    }
    if method != "POST" {
        return ScopeNeed::Full;
    }
    if srv::native_request_session_id_from_path(path).is_some() {
        let native = body.pointer("/native/message/method").and_then(Value::as_str).unwrap_or("");
        return if NATIVE_READ.contains(&native) {
            ScopeNeed::Read
        } else if NATIVE_SEND.contains(&native) {
            ScopeNeed::Chat
        } else {
            ScopeNeed::Full
        };
    }
    if srv::cutex_request_session_id_from_path(path).is_some() {
        let cutex = body["method"].as_str().unwrap_or("");
        return if CUTEX_READ.contains(&cutex) {
            ScopeNeed::Read
        } else if CUTEX_SEND.contains(&cutex) || CUTEX_CHAT.contains(&cutex) {
            ScopeNeed::Chat
        } else {
            ScopeNeed::Full
        };
    }
    if let Some(session) = srv::server_response_session_id_from_path(path) {
        return server_response_need(pending_method(&session, &native_response_id(body)).as_deref(), body);
    }
    if super::attachments::session_id_from_path(path).is_some() {
        return ScopeNeed::Chat;
    }
    ScopeNeed::Full
}

/// The method of the native server request `id` of a session in the runtime
/// generation the response names (`If-Match`): the record delivery would
/// claim. Native request ids restart with every connection, so another
/// generation's request with the same id says nothing about this answer.
/// No valid `If-Match` = unknown (the response handler refuses it anyway).
fn server_request_method(request: &SimpleHttpRequest) -> impl Fn(&str, &Value) -> Option<String> {
    let generation = request
        .headers
        .get("if-match")
        .and_then(|value| super::server::parse_runtime_generation_precondition(value).ok());
    move |session, id| super::server_requests::request_method(session, generation?, id).ok().flatten()
}

fn scope_allows(scope: DeviceScope, need: ScopeNeed) -> bool {
    match need {
        ScopeNeed::Read => true,
        ScopeNeed::Chat => scope >= DeviceScope::Chat,
        ScopeNeed::Full => scope.is_full(),
    }
}

/// The device-scope gate: one place for every narrowed client / device
/// token (owner-bound or not; the user gate runs afterwards, so the
/// effective rights are the user's rights ∩ the device scope). A `chat`
/// device's input is limited like a member's: `text` and `localImage` of an
/// attachment this token uploaded to the session.
pub fn device_scope_gate(stream: &mut TcpStream, request: &SimpleHttpRequest, scope: DeviceScope) -> Gate {
    if scope.is_full() {
        return Gate::Continue;
    }
    let path = request.path.split('?').next().unwrap_or(&request.path);
    if super::owner_images::received_image_path(path).is_some() {
        return not_found(stream, "image_not_found");
    }
    if super::attention::is_path(path)
        && crate::management::listeners::current_client_token().as_ref()
            .is_some_and(super::attention::allows_narrowed_device)
    {
        return Gate::Continue;
    }
    let body: Value = if request.method == "POST" {
        serde_json::from_slice(&request.body).unwrap_or(Value::Null)
    } else {
        Value::Null
    };
    let token = crate::management::listeners::current_client_token().map(|token| token.token_id);
    let need = scope_need(&request.method, path, &body, token.as_deref(), server_request_method(request));
    if !scope_allows(scope, need) {
        if request.method == "POST"
            && super::server::cutex_request_session_id_from_path(path).is_some()
            && body["method"].as_str() == Some("cutex/session/autoOnlineOnBoot/update")
        {
            return if crate::management::users::caller_is_owner() {
                deny(stream, "cutex_method_denied", "only the owner with full access can change boot auto-online", json!({}))
            } else {
                deny(stream, "owner_required", "this cutex method is the host owner's", json!({ "method": body["method"] }))
            };
        }
        let required = if need == ScopeNeed::Chat { "chat" } else { "full" };
        return deny(
            stream,
            "device_scope_denied",
            "this device's scope does not allow this request",
            json!({ "scope": scope, "required": required }),
        );
    }
    if need == ScopeNeed::Chat {
        if let Some(session) = super::server::cutex_request_session_id_from_path(path) {
            if CUTEX_SEND.contains(&body["method"].as_str().unwrap_or("")) {
                match check_input_for(&body["params"], &session) {
                    Ok(()) => {}
                    Err(InputRefusal::Type) => {
                        return deny(
                            stream,
                            "input_type_not_allowed",
                            "only text and own attachment (localImage) input is allowed for this device",
                            json!({ "scope": scope }),
                        )
                    }
                    Err(InputRefusal::NotOwnAttachment) => {
                        return deny(
                            stream,
                            "attachment_not_owned",
                            "localImage must be an attachment this device uploaded to this session",
                            json!({ "scope": scope }),
                        )
                    }
                }
            }
        }
    }
    Gate::Continue
}

fn send_not_granted(stream: &mut TcpStream) -> Gate {
    deny(stream, "send_not_granted", "this user may read these agents but not send to them", json!({}))
}

fn retain_array(value: &mut Value, key: &str, mut keep: impl FnMut(&Value) -> bool) {
    if let Some(items) = value.get_mut(key).and_then(Value::as_array_mut) {
        items.retain(|item| keep(item));
    }
}

/// Query names the scoped gate decides on (r290 P1: refused when repeated).
const GATE_QUERY_NAMES: &[&str] = &[
    "includeHidden", "lifecycle", "updatedBefore", "cursor", "idPrefix", "limit", "project", "session", "forSession",
];

fn rewrite_query(full_path: &str, key: &str, value: &str) -> String {
    let (path, query) = full_path.split_once('?').unwrap_or((full_path, ""));
    let mut pairs: Vec<(String, String)> = url::form_urlencoded::parse(query.as_bytes())
        .filter(|(name, _)| name != key)
        .map(|(n, v)| (n.into_owned(), v.into_owned()))
        .collect();
    pairs.push((key.to_string(), value.to_string()));
    let encoded = url::form_urlencoded::Serializer::new(String::new()).extend_pairs(pairs).finish();
    format!("{path}?{encoded}")
}

/// An ask is visible when both ends are local agents the user sees (or the
/// owner asked) and no peer is involved (§2.4: a peer's agents never appear).
pub fn ask_visible(state: &crate::asks::store::AskState, ask_id: &str, scope: &Scope) -> bool {
    state.asks.get(ask_id).is_some_and(|ask| ask_record_visible(ask, scope))
}

fn ask_record_visible(ask: &crate::asks::model::AskRecord, scope: &Scope) -> bool {
    crate::asks::collection_window::Visibility { sessions: scope.sessions(), limit: 1 }.allows(ask)
}

enum AskTarget {
    Allowed,
    /// No askId / questionId: let the handler refuse it.
    Invalid,
    /// Unknown, invisible or unrelated to the path session (404 code).
    Hidden(&'static str),
}

/// The relevance check of a delegation command: `askId` (or the ask of
/// `questionId`) must be visible to the user and the request path's
/// session must be its requester or target.
fn ask_command_target(
    state: &crate::asks::store::AskState,
    method: &str,
    params: &Value,
    path_session: &str,
    scope: &Scope,
) -> AskTarget {
    let (ask_id, missing) = if method=="cutex/ask/respond" {
        let Some(question)=params.get("questionId") else{return AskTarget::Invalid;};
        let Some(question) = question.as_str().filter(|id| !id.is_empty()) else {
            return AskTarget::Invalid;
        };
        match state.questions.get(question) {
            Some(record) => (record.ask_id.as_str(), "question_not_found"),
            None => return AskTarget::Hidden("question_not_found"),
        }
    } else {
        match params.get("askId").and_then(Value::as_str).filter(|id| !id.is_empty()) {
            Some(id) => (id, "ask_not_found"),
            None => return AskTarget::Invalid,
        }
    };
    let Some(ask) = state.asks.get(ask_id) else {
        return AskTarget::Hidden(missing);
    };
    let requester_session = match &ask.requester {
        crate::asks::model::Requester::Agent { cutex_session_id, .. } => Some(cutex_session_id.as_str()),
        _ => None,
    };
    let related = ask.target_cutex_session_id == path_session || requester_session == Some(path_session);
    if related && ask_visible(state, ask_id, scope) {
        AskTarget::Allowed
    } else {
        AskTarget::Hidden(missing)
    }
}

/// A sending user's P2 ask permission is scoped authority, not a Human owner
/// proof. Reuse the HTTP gate's method, visibility and endpoint checks when
/// entering the ask command handler without minting owner provenance.
pub(super) fn scoped_ask_command_authorized(session:&str,method:&str,params:&Value)->anyhow::Result<bool> {
    let Some(crate::management::users::Principal::User{grant,..})=crate::management::users::current_principal() else{return Ok(false);};
    if !CUTEX_ASK.contains(&method) {return Ok(false);}
    let scope=Scope::load(&grant)?;
    if !scope.sees_session(session) || !scope.may_send(session) {return Ok(false);}
    let inputs:Vec<&str>=["askId","questionId"].iter().filter_map(|key|params[*key].as_str()).collect();
    let state=crate::asks::store::AskStore::open_default()?.lookup_snapshot(&inputs)?;
    Ok(matches!(ask_command_target(&state,method,params,session,&scope),AskTarget::Allowed|AskTarget::Invalid))
}

/// Cache only the last requested ask for event filtering.
#[derive(Default)]
struct AskVisibility {
    state: std::cell::RefCell<Option<(std::time::Instant, crate::asks::model::AskRecord)>>,
}

impl AskVisibility {
    fn visible(&self, ask_id: &str, scope: &Scope) -> bool {
        let mut cell = self.state.borrow_mut();
        if cell.as_ref().is_none_or(|(at, ask)| at.elapsed() > std::time::Duration::from_secs(2) || ask.ask_id != ask_id) {
            match crate::asks::store::AskStore::open_default().and_then(|store| store.overview_ask(ask_id)) {
                Ok(Some(ask)) => *cell = Some((std::time::Instant::now(), ask)),
                _ => return false,
            }
        }
        cell.as_ref().is_some_and(|(_, ask)| ask_record_visible(ask, scope))
    }
}

const HOST_EVENTS: &str = super::services::HOST_EVENT_SESSION_ID;

/// The user id of the current request's non-owner principal.
fn current_user_id() -> Option<String> {
    match crate::management::users::current_principal()? {
        Principal::User { id, .. } => Some(id),
        _ => None,
    }
}

/// `user` = the non-owner user of the stream: host events are the owner's,
/// except `cutex/client/*` for that user's own desktop instances
/// (client-remote-close).
fn event_visible(event: &super::model::EventEnvelope, scope: &Scope, asks: &AskVisibility, user: Option<&str>) -> bool {
    if event.cutex_session_id == HOST_EVENTS {
        return match (&event.cutex, user) {
            (Some(message), Some(user)) if message.method == crate::chat_bubbles::CHANGED_EVENT => {
                match message.params["area"].as_str() {
                    Some("library") => true,
                    Some("user" | "colors") => message.params["userId"].as_str() == Some(user),
                    _ => false,
                }
            }
            (Some(message), Some(user)) if message.method == crate::peers::profiles::USERS_CHANGED
                && message.params["reason"] == "chatBubble" => {
                message.params["userId"].as_str() == Some(user)
            }
            (Some(message), Some(user)) if message.method == crate::management::user_layout::CHANGED => {
                message.params["docKey"].as_str() == Some(user)
            }
            (Some(message), Some(user)) if message.method.starts_with("cutex/client/") => {
                super::clients_api::event_for_user(&message.params, user)
            }
            (Some(message), _) if message.method == super::project_agendas::CHANGED
                || message.method == super::project_events::APPENDED_EVENT => {
                message.params["projectId"].as_str().is_some_and(|project| scope.sees_project(project))
            }
            _ => false,
        };
    }
    if event.cutex_session_id.is_empty() || !scope.sees_session(&event.cutex_session_id) {
        return false;
    }
    match &event.cutex {
        Some(message) if message.method.starts_with("cutex/ask") || message.method.starts_with("cutex/peers") => {
            message.params["askId"].as_str().is_some_and(|id| asks.visible(id, scope))
        }
        Some(message) if owner_only_event(&message.method) => false,
        _ => true,
    }
}

/// Events of owner-only features that may carry a visible agent's session id: workflows (routes,
/// settings and approvals are owner-only, so are their run / step / log events).
fn owner_only_event(method: &str) -> bool {
    method.starts_with("cutex/workflow")
}

fn event_visible_json(event: &Value, scope: &Scope, asks: &AskVisibility, user: Option<&str>) -> bool {
    match serde_json::from_value::<super::model::EventEnvelope>(event.clone()) {
        Ok(event) => event_visible(&event, scope, asks, user),
        Err(_) => false,
    }
}

/// Project-log rows a non-owner may see (the route already checked the
/// project): rows of its agents and the project's own rows (membership,
/// gaps, agent-less artifacts / approvals); delegations only when the ask is
/// visible; workflow runs are the owner's.
fn project_event_visible(row: &super::project_events::ProjectEvent, scope: &Scope, asks: &AskVisibility) -> bool {
    if !scope.sees_project(&row.project_id) || row.kind.starts_with("workflow.") {
        return false;
    }
    if let Some(ask) = row.refs.ask_id.as_deref().filter(|_| row.kind.starts_with("ask.")) {
        return asks.visible(ask, scope);
    }
    row.cutex_session_id.as_deref().is_none_or(|session| scope.sees_session(session))
}

/// Summary journal events a non-owner may see: its agents' rows and turn
/// ends, and resyncs. Host-wide counts and owner messages are the owner's.
pub fn summary_event_visible(name: &str, data: &Value, scope: &Scope) -> bool {
    let agent = |value: &Value| value.as_str().is_some_and(|id| scope.sees_session(id));
    match name {
        "cutex/summary/agentChanged" => agent(&data["agent"]["id"]),
        "cutex/summary/agentRemoved" | "cutex/summary/turnEnded" => agent(&data["id"]),
        "cutex/summary/resync" => true,
        _ => false,
    }
}

pub fn filter_summary(value: &mut Value, scope: &Scope) {
    if let Some(summary) = value.as_object_mut() {
        summary.remove("workflowNeeds");
    }
    retain_array(value, "agents", |row| row["id"].as_str().is_some_and(|id| scope.sees_session(id)));
    let projects: HashSet<String> = value["agents"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| row["projectId"].as_str().map(str::to_string))
        .collect();
    retain_array(value, "projects", |project| {
        project["id"].as_str().is_some_and(|id| projects.contains(id) && scope.sees_project(id))
    });
    let needs = value["agents"]
        .as_array()
        .map(|rows| rows.iter().filter(|row| row["needs"].as_array().is_some_and(|n| !n.is_empty())).count())
        .unwrap_or(0);
    value["needsYouCount"] = json!(needs);
}

pub fn filter_projects(value: &mut Value, scope: &Scope) {
    retain_array(value, "projects", |project| {
        project["project_id"].as_str().or(project["projectId"].as_str()).is_some_and(|id| scope.sees_project(id))
    });
    if let Some(object) = value.as_object_mut() {
        object.remove("archived_projects");
        object.remove("archivedProjects");
        object.remove("available_agents");
        object.remove("availableAgents");
    }
}

fn write_host_read(stream: &mut TcpStream, path: &str, principal: &Principal) -> anyhow::Result<()> {
    if path == super::project_workspace_root::PATH {
        return super::project_workspace_root::get(stream);
    }
    if path == "/v2/host" {
        let mut host = super::host_info::host_resource();
        if !principal.is_owner() {
            if let Some(object) = host.as_object_mut() {
                object.remove("executable");
            }
        }
        return write_json_response(stream, 200, "OK", &host);
    }
    write_json_response(stream, 200, "OK", &capabilities_for(principal))
}

/// `GET /v2/capabilities` with the caller's `user`.
pub fn capabilities_for(principal: &Principal) -> Value {
    let mut value = super::capabilities::capabilities_resource();
    let owner_name = crate::management::users::UserStore::open_default()
        .and_then(|users| users.snapshot())
        .ok()
        .and_then(|state| state.user(crate::management::users::OWNER).map(|u| u.name.clone()));
    value["user"] = principal.capability_view(owner_name.as_deref());
    if let Some(me) = crate::management::user_profiles::me(Some(principal)) {
        crate::management::user_profiles::decorate_default(&mut value["user"], &me);
    }
    // user-own-token: the client / device token of this request (null = the
    // root credential, or a token revoked since it was verified).
    value["user"]["token"] = crate::management::listeners::current_client_token()
        .and_then(|token| super::users_api::own_token_view(&token.token_id))
        .unwrap_or(Value::Null);
    // device-scope: what this connection may do on top of the user's rights
    // (the root credential: full).
    let scope = crate::management::listeners::current_client_token().map_or(DeviceScope::Full, |token| token.scope);
    value["user"]["scope"] = json!(scope);
    // owner-local-only: whether this connection counts as the host itself
    // (the root credential, or an owner token issued by `client-token issue`
    // on the host, on a loopback listener: the local or an SSH-tunnelled
    // desktop). Root-identity actions also need `scope` full.
    value["user"]["ownerLocal"] = json!(crate::management::users::request_is_owner_local());
    if principal.is_owner() && crate::maintenance::is_configured() {
        value["features"]["hostMaintenanceV1"] = json!(true);
        if let Some(features) = value["featureList"].as_array_mut() {
            features.push(json!("host-maintenance-v1"));
        }
    }
    value
}

/// Exposed for tests: the grant of a principal (owner = none).
pub fn grant_of(principal: &Principal) -> Option<&Grant> {
    match principal {
        Principal::User { grant, .. } => Some(grant),
        _ => None,
    }
}

#[cfg(test)]
#[path = "access_tests.rs"]
mod tests;

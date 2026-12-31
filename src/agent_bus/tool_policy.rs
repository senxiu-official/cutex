//! Which cutex MCP tools an agent is shown, by role (owner decision
//! 2026-10-07: tools a role cannot use are not listed at all).
//!
//! [`CUTEX_TOOL_RULES`] is the single table. Every tool the MCP adapter
//! defines must have a rule (a test enforces it); new tools are added here
//! with their audience. Listing is not authority: every call is still
//! authorized by the Agent Bus and its providers. A fresh listing evaluates
//! current roles even if the runtime was launched under a different role.

use serde::Serialize;
use serde_json::Value;

use crate::agent_management::AgentManagementSnapshot;
use crate::config::owner_notify::OwnerNotifySettings;
use crate::session::model::CutexSessionRecord;

/// Who may see a tool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Audience {
    /// A dedicated, enabled Personal Assistant, checked separately by session.
    PersonalAssistant,
    /// Every agent.
    Everyone,
    /// Project Directors and delegated Agent Operators.
    ProjectManagers,
    /// Current project Directors only, not delegated operators.
    ProjectDirectors,
    /// Agents that talk to the owner: Directors and agents not created by
    /// another agent (owner decision 2026-10-08). Subject to the owner's
    /// `ownerNotify.toolAudience` knob ([`owner_notify_admits`]).
    OwnerFacing,
}

/// One row of the role → tool table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ToolRule {
    pub tool: &'static str,
    pub audience: Audience,
}

const fn rule(tool: &'static str, audience: Audience) -> ToolRule {
    ToolRule { tool, audience }
}

/// The role → tool table for the `cutex` MCP server.
pub const CUTEX_TOOL_RULES: &[ToolRule] = &[
    rule(crate::member_requests::TOOL, Audience::Everyone),
    rule(crate::launch::scoped_mcp::registered::AGENT_TOOL, Audience::ProjectDirectors),
    rule("pa_file_write_check", Audience::PersonalAssistant),
    rule("pa_self", Audience::PersonalAssistant),
    rule("pa_brief_read", Audience::PersonalAssistant),
    rule("pa_brief_write", Audience::PersonalAssistant),
    rule("pa_owner_notes_read", Audience::PersonalAssistant),
    rule("pa_project_list", Audience::PersonalAssistant),
    rule("pa_project_read", Audience::PersonalAssistant),
    rule(crate::personal_assistants::project_activity::NAME, Audience::PersonalAssistant),
    rule("pa_project_manage", Audience::PersonalAssistant),
    rule("pa_project_roles", Audience::PersonalAssistant),
    rule(crate::personal_assistants::director_runtime::NAME, Audience::PersonalAssistant),
    rule("pa_project_action_status", Audience::PersonalAssistant),
    rule(crate::personal_assistants::standalone::SEARCH, Audience::PersonalAssistant),
    rule(crate::personal_assistants::standalone::PREVIEW, Audience::PersonalAssistant),
    rule(crate::personal_assistants::standalone::ARCHIVE, Audience::PersonalAssistant),
    rule(crate::personal_assistants::standalone::BATCH, Audience::PersonalAssistant),
    rule(crate::personal_assistants::profile_access::READ, Audience::PersonalAssistant),
    rule(crate::personal_assistants::profile_access::SUGGEST, Audience::PersonalAssistant),
    rule(crate::personal_assistants::profile_access::CREDITS, Audience::PersonalAssistant),
    rule(crate::personal_assistants::profile_access::RESET, Audience::PersonalAssistant),
    rule("pa_owner_instruction_read", Audience::PersonalAssistant),
    rule("pa_schedule_manage", Audience::PersonalAssistant),
    rule("pa_schedule_list", Audience::PersonalAssistant),
    rule("pa_schedule_read", Audience::PersonalAssistant),
    rule("pa_schedule_history", Audience::PersonalAssistant),
    rule("pa_brief_schedule_set", Audience::PersonalAssistant),
    rule("pa_self_action", Audience::PersonalAssistant),
    rule("pa_self_action_read", Audience::PersonalAssistant),
    rule("pa_request_prepare", Audience::PersonalAssistant),
    rule("pa_member_runtime", Audience::PersonalAssistant),
    rule("pa_member_pause", Audience::PersonalAssistant),
    rule("pa_member_settings", Audience::PersonalAssistant),
    rule("pa_member_rename", Audience::PersonalAssistant),
    rule("pa_project_agenda", Audience::PersonalAssistant),
    rule("pa_memos", Audience::PersonalAssistant),
    rule("pa_schedules", Audience::PersonalAssistant),
    rule("pa_upgrade_status", Audience::PersonalAssistant),
    rule("pa_contact_inbox", Audience::PersonalAssistant),
    rule("pa_contact_reply", Audience::PersonalAssistant),
    rule("pa_communication_send", Audience::PersonalAssistant),
    rule("pa_communication_inbox", Audience::PersonalAssistant),
    rule("pa_communication_read", Audience::PersonalAssistant),
    rule("pa_communication_respond", Audience::PersonalAssistant),
    rule("director_contact_assistant", Audience::ProjectDirectors),
    rule("director_contact_receipt", Audience::ProjectDirectors),
    rule("pa_request_revise", Audience::PersonalAssistant),
    rule("pa_request_list", Audience::PersonalAssistant),
    rule("pa_request_read", Audience::PersonalAssistant),
    rule("pa_request_verify", Audience::PersonalAssistant),
    rule("pa_request_followup_set", Audience::PersonalAssistant),
    rule("pa_request_cancel", Audience::PersonalAssistant),
    rule("pa_memory_search", Audience::PersonalAssistant),
    rule("pa_memory_write", Audience::PersonalAssistant),
    rule("pa_agenda_read", Audience::PersonalAssistant),
    rule("pa_reminder_set", Audience::PersonalAssistant),
    rule("pa_reminder_cancel", Audience::PersonalAssistant),
    rule("director_request_list", Audience::ProjectDirectors),
    rule("director_request_image_read", Audience::ProjectDirectors),
    rule("director_request_respond", Audience::ProjectDirectors),
    rule("director_request_stop_ack", Audience::ProjectDirectors),
    rule("browser_list", Audience::Everyone),
    rule("browser_read", Audience::Everyone),
    rule("browser_find", Audience::Everyone),
    rule("browser_act", Audience::Everyone),
    rule("browser_navigate", Audience::Everyone),
    rule("browser_screenshot", Audience::Everyone),
    rule("browser_release", Audience::Everyone),
    rule("browser_open", Audience::Everyone),
    rule("browser_identities", Audience::Everyone),
    rule("browser_claim", Audience::Everyone),
    rule("browser_files", Audience::Everyone),
    rule("browser_visit", Audience::Everyone),
    rule("browser", Audience::Everyone),
    rule("browser_script", Audience::Everyone),
    rule("browser_script_reset", Audience::Everyone),
    // Delegations (委托, asks design §6.3): every role, inside the boundary.
    // delegation_wait is also subject to the profile's delegationWait.
    rule("director_handover_review", Audience::ProjectDirectors),
    rule("director_start_review", Audience::ProjectDirectors),
    rule("director_start_read", Audience::ProjectDirectors),
    rule("agent_list", Audience::Everyone),
    rule("agent_name_history", Audience::Everyone),
    rule("action_status", Audience::Everyone),
    rule("agent_pause", Audience::ProjectDirectors),
    rule("agent_resume", Audience::ProjectDirectors),
    rule("quota_guard", Audience::ProjectDirectors),
    rule("agent_delegate", Audience::Everyone),
    rule("delegation_wait", Audience::Everyone),
    rule("delegation_stop", Audience::Everyone),
    rule("delegation_close", Audience::Everyone),
    rule("delegation_read", Audience::Everyone),
    rule("delegation_notices_read", Audience::Everyone),
    rule("delegation_progress", Audience::Everyone),
    rule("delegation_deliver", Audience::Everyone), // r290 P14
    rule("question_answer", Audience::Everyone),
    rule("agent_tell", Audience::Everyone),
    rule("delegation_await", Audience::Everyone),
    rule("delegation_resume", Audience::Everyone),
    rule("delegation_reopen", Audience::Everyone),
    rule("delegation_routing", Audience::ProjectDirectors),
    // The full text of an overlength message (doc- id; message tool family).
    rule("read_overlength_content", Audience::Everyone),
    // Artifacts (results for the owner and other agents; own project and
    // own session scope).
    rule("artifact_publish", Audience::Everyone),
    rule("artifact_list", Audience::Everyone),
    rule("artifact_read", Audience::Everyone),
    rule("artifact_notify_readers", Audience::Everyone),
    rule("artifact_readers", Audience::Everyone),
    rule("artifact_archive", Audience::Everyone),
    rule(crate::management::v2::file_data::TASK_FILE_READ_TOOL, Audience::Everyone),
    rule("mention_grant_list", Audience::Everyone),
    rule("mention_grant_reshare", Audience::Everyone),
    rule("profile_list", Audience::ProjectManagers), // r290 P12.
    // Workflows (W1): an approved script fans out to one-shot step agents.
    // Step sessions are refused server-side (one level only).
    rule("workflow_start", Audience::Everyone),
    rule("workflow_read", Audience::Everyone),
    rule("workflow_list", Audience::Everyone),
    rule("workflow_stop", Audience::Everyone),
    // Reminders.
    rule("alarm_set", Audience::Everyone),
    rule("alarm_list", Audience::Everyone),
    rule("schedule_list", Audience::Everyone), // r290 P5: own-target read only.
    rule("alarm_cancel", Audience::Everyone),
    // Web services (registry; managed runtimes may need owner approval).
    rule("service_register", Audience::Everyone),
    rule("service_update", Audience::Everyone),
    rule("service_restart", Audience::Everyone),
    rule("service_stop", Audience::Everyone),
    rule("service_touch", Audience::Everyone),
    rule("service_unregister", Audience::Everyone),
    rule("service_list", Audience::Everyone),
    // Search-only provider request; also subject to the profile's
    // searchTool (Codex API-key profiles, `web_search::enabled_for_record`).
    rule("web_search", Audience::Everyone),
    // Project management (members, lifecycle): Director and operators.
    rule("agent_create", Audience::ProjectManagers),
    rule("agent_archive", Audience::ProjectManagers),
    rule("agent_restore", Audience::ProjectManagers),
    rule("member_runtime", Audience::ProjectManagers),
    rule("member_settings", Audience::ProjectDirectors),
    rule("member_replace", Audience::ProjectManagers),
    // Agent → owner messages (docs/research/owner-notify.md).
    rule("owner_notify", Audience::OwnerFacing),
    // 备忘: follow the global audience. Individual notification grants do not apply.
    rule("owner_pin", Audience::OwnerFacing),
    rule("owner_pins", Audience::OwnerFacing),
];

/// The caller's roles, as far as tool listing is concerned.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct AgentRoles {
    pub director: bool,
    pub operator: bool,
    /// Created by another agent (a Director, operator or agent): a child
    /// in the trust model, not an owner-created agent.
    #[serde(default)]
    pub agent_created: bool,
}

/// Whether `roles` are offered `owner_notify` under the owner's
/// `ownerNotify.toolAudience` (`ownerFacing` | `everyone` | `directors` |
/// `none`).
pub fn owner_notify_admits(roles: AgentRoles, audience: &str) -> bool {
    match audience {
        "everyone" => true,
        "directors" => roles.director,
        "none" => false,
        _ => roles.director || !roles.agent_created,
    }
}

/// Server-side check for owner pins, which follow the global audience.
pub fn owner_pins_allowed(cutex_session_id: &str, audience: &str) -> bool {
    roles_for_session(cutex_session_id).is_ok_and(|roles| owner_notify_admits(roles, audience))
}

fn owner_notify_session_admits(roles: AgentRoles, settings: &OwnerNotifySettings, record: Option<&CutexSessionRecord>) -> bool {
    let audience = settings.tool_audience.as_str();
    audience != "none" && record.is_some_and(|record| {
        (owner_notify_admits(roles, audience) || settings.allowed_agents.contains(&record.cutex_session_id))
            && owner_notify_agent_active(record)
    })
}

pub(crate) fn owner_notify_agent_active(record: &CutexSessionRecord) -> bool {
    !record.is_owned_session() && !crate::agent_management::agent_execution_blocked(record)
}

/// Agent Bus call admission uses the same policy as both tool lists and checks
/// the durable session even if the caller cached its previous tool list.
pub fn owner_notify_allowed(cutex_session_id: &str, settings: &OwnerNotifySettings) -> bool {
    roles_for_session(cutex_session_id).is_ok_and(|roles| {
        owner_notify_session_admits(roles, settings, session_record(cutex_session_id).as_ref())
    })
}

impl Audience {
    pub fn admits(self, roles: AgentRoles) -> bool {
        match self {
            Self::PersonalAssistant => false,
            Self::Everyone => true,
            Self::ProjectManagers => roles.director || roles.operator,
            Self::ProjectDirectors => roles.director,
            Self::OwnerFacing => owner_notify_admits(roles, "ownerFacing"),
        }
    }
}

/// The audience of a tool name; `None` for a tool without a rule.
pub fn audience(tool: &str) -> Option<Audience> {
    CUTEX_TOOL_RULES
        .iter()
        .find(|rule| rule.tool == tool)
        .map(|rule| rule.audience)
}

/// Tool names visible to `roles`, in table order (default owner-notify
/// audience).
pub fn tool_names_for(roles: AgentRoles) -> Vec<&'static str> {
    tool_names_for_audience(roles, "ownerFacing", owner_notify_admits(roles, "ownerFacing"))
}

/// Tool names visible to `roles` with the global audience and session admission for owner_notify.
fn tool_names_for_audience(roles: AgentRoles, owner_notify_audience: &str, notify_allowed: bool) -> Vec<&'static str> {
    CUTEX_TOOL_RULES
        .iter()
        .filter(|rule| match (rule.tool, rule.audience) {
            (crate::owner_notify::tool::OWNER_NOTIFY, _) => notify_allowed,
            (_, Audience::OwnerFacing) => owner_notify_admits(roles, owner_notify_audience),
            (_, audience) => audience.admits(roles),
        })
        .map(|rule| rule.tool)
        .collect()
}

/// Keep only the named tools in an MCP `tools/list` result (`{"tools": [...]}`).
pub fn retain_tools(list: &mut Value, allowed: &[String]) {
    if let Some(tools) = list.get_mut("tools").and_then(Value::as_array_mut) {
        tools.retain(|tool| {
            tool.get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| allowed.iter().any(|allowed| allowed == name))
        });
    }
}

/// Drop the named tools from an MCP `tools/list` result.
pub fn retain_tools_except(list: &mut Value, removed: &[&str]) {
    if let Some(tools) = list.get_mut("tools").and_then(Value::as_array_mut) {
        tools.retain(|tool| !tool.get("name").and_then(Value::as_str).is_some_and(|name| removed.contains(&name)));
    }
}

/// The tools an owned session (the owner's quick chat) is offered: the
/// browser tools and `web_search`, each only when its profile opts in.
fn owned_session_tools(browser: Option<crate::agent_bus::mcp_browser::Surface>, search: bool) -> Vec<&'static str> {
    let mut tools: Vec<&'static str> = browser.map_or_else(Vec::new, |surface| surface.tools().to_vec());
    if browser.is_some() {
        tools.push(crate::management::v2::file_data::TASK_FILE_READ_TOOL);
    }
    if search {
        tools.push(crate::agent_bus::web_search::TOOL);
    }
    tools
}

/// Whether a session is offered `web_search` (fails closed).
pub fn search_tool_enabled(cutex_session_id: &str) -> bool {
    session_record(cutex_session_id).is_some_and(|record| crate::agent_bus::web_search::enabled_for_record(&record))
}

fn registered_mcp_visible(roles: Option<AgentRoles>, assistant: bool) -> bool {
    assistant || roles.is_some_and(|roles| roles.director)
}

fn project_registered_mcp(list: &mut Value, roles: Option<AgentRoles>, assistant: bool) {
    use crate::launch::scoped_mcp::registered::{AGENT_TOOL, tool_definition};
    let Some(tools) = list["tools"].as_array_mut() else { return };
    tools.retain(|tool| tool["name"] != AGENT_TOOL);
    if registered_mcp_visible(roles, assistant) {
        tools.push(tool_definition());
    }
}
/// Remove tools that require an established project role.
pub(super) fn remove_project_role_tools(list: &mut Value) {
    if let Some(tools) = list["tools"].as_array_mut() {
        tools.retain(|tool| !tool["name"].as_str().is_some_and(requires_project_role));
    }
}

pub(super) fn requires_project_role(tool: &str) -> bool {
    matches!(audience(tool), Some(Audience::ProjectDirectors | Audience::ProjectManagers))
        || tool == crate::project_agendas::tools::NAME
}

/// The cutex MCP `tools/list` result for one agent, filtered by current roles.
pub fn tools_list_for_session(cutex_session_id: &str) -> Value {
    crate::agent_bus::mcp::account::catalog(session_catalog(cutex_session_id))
}

fn session_catalog(cutex_session_id: &str) -> Value {
    let record = session_record(cutex_session_id);
    let claude = record.as_ref().is_some_and(|record| {
        record.runtime_backend == crate::session::model::CutexSessionRuntimeBackend::ClaudeSubscription
    });
    let runtime = if claude { crate::asks::tools::ToolRuntime::Claude } else { crate::asks::tools::ToolRuntime::Codex };
    let wait = delegation_wait_enabled(cutex_session_id);
    let mut list = crate::agent_bus::mcp::tools_for(runtime, wait);
    let assistant = assistant_tools(cutex_session_id);
    if let AssistantTools::Restricted(names) = assistant {
        retain_tools(&mut list, &names);
        if !names.is_empty() {
            if let Some(scope) = crate::project_agendas::tools::surface(cutex_session_id).filter(|scope| !scope.artifact_only) {
                crate::project_agendas::tools::project_listing(&mut list, scope);
            }
        }
        return list;
    }
    retain_tools_except(&mut list, crate::personal_assistants::tools::ASSISTANT);
    let search = search_tool_enabled(cutex_session_id);
    if record.as_ref().is_some_and(|record| record.is_owned_session()) {
        // A quick chat is no Agent Bus agent: at most the browser tools and
        // web_search.
        let allowed: Vec<String> = owned_session_tools(browser_surface(cutex_session_id), search)
            .into_iter()
            .map(str::to_string)
            .collect();
        retain_tools(&mut list, &allowed);
        return list;
    }
    let roles = roles_for_session(cutex_session_id).ok();
    if let Some(roles) = roles {
        let settings = crate::config::owner_notify::current();
        let notify_allowed = owner_notify_session_admits(roles, &settings, record.as_ref());
        let allowed: Vec<String> = tool_names_for_audience(roles, &settings.tool_audience, notify_allowed)
            .into_iter()
            .map(str::to_string)
            .collect();
        retain_tools(&mut list, &allowed);
    } else {
        remove_project_role_tools(&mut list);
        retain_tools_except(&mut list, &[crate::owner_notify::tool::OWNER_NOTIFY]);
    }
    let browser = browser_surface(cutex_session_id);
    crate::agent_bus::mcp_browser::filter_listing(&mut list, browser);
    if browser.is_none() {
        retain_tools_except(&mut list, &[crate::management::v2::file_data::TASK_FILE_READ_TOOL]);
    }
    if !search {
        retain_tools_except(&mut list, &[crate::agent_bus::web_search::TOOL]);
    }
    if matches!(assistant, AssistantTools::NormalAgent) {
        list["tools"].as_array_mut().expect("tool list").extend(crate::personal_assistants::tools::definitions()
            .into_iter().filter(|tool|crate::personal_assistants::tools::ASSISTANT.contains(&tool["name"].as_str().unwrap_or(""))));
    }
    project_registered_mcp(&mut list, roles, matches!(assistant, AssistantTools::NormalAgent));
    if let Some(scope) = crate::project_agendas::tools::surface(cutex_session_id) {
        if scope.artifact_only || roles.is_some_and(|r| r.director || r.operator) || matches!(assistant, AssistantTools::NormalAgent) {
            crate::project_agendas::tools::project_listing(&mut list, scope);
        }
    }
    if crate::owner_variables::enabled(cutex_session_id) {
        list["tools"].as_array_mut().expect("tool list").push(crate::owner_variables::tool_definition());
    }
    list
}

/// Unlike legacy role visibility, browser opt-in always fails closed.
pub fn browser_tools_enabled(cutex_session_id: &str) -> bool {
    let Some(record) = session_record(cutex_session_id) else { return false; };
    browser_tools_for_record(&record)
}

/// The browser tool surface a session's model is offered; `None` = no
/// browser tools (fails closed like [`browser_tools_enabled`]).
pub fn browser_surface(cutex_session_id: &str) -> Option<crate::agent_bus::mcp_browser::Surface> {
    browser_surface_for_record(&session_record(cutex_session_id)?)
}

pub fn browser_surface_for_record(record: &crate::session::model::CutexSessionRecord) -> Option<crate::agent_bus::mcp_browser::Surface> {
    with_profiles(|store| browser_surface_for_record_in(record, store)).flatten()
}

/// The browser decisions' one read of the profile store (`None`: unreadable).
fn with_profiles<T>(read: impl FnOnce(&crate::profiles::model::AccountsStore) -> T) -> Option<T> {
    crate::profiles::settings_api::load_store().ok().map(|store| read(&store))
}

/// Design 059: the profile's `browserToolSurface` (default auto). `auto` and
/// `command` give the one `browser` tool where the runtime can carry it, else
/// the legacy tools; a Claude adapter must declare `browserCommand` (its
/// image handling is by tool name). Read at each listing, so a running
/// session moves to a new choice at its next runtime start; calls to either
/// surface's names stay accepted.
pub fn browser_surface_for_record_in(
    record: &crate::session::model::CutexSessionRecord,
    profiles: &crate::profiles::model::AccountsStore,
) -> Option<crate::agent_bus::mcp_browser::Surface> {
    use crate::agent_bus::mcp_browser::Surface;
    use crate::profiles::model::BrowserToolSurface;
    if !browser_tools_for_record_in(record, profiles) { return None; }
    let profile = crate::profiles::session_profile::effective(record, profiles)?;
    Some(match profile.browser_tool_surface {
        BrowserToolSurface::Legacy => Surface::Legacy,
        BrowserToolSurface::Command => {
            if runtime_carries_browser_command(record) { Surface::Command } else { Surface::Legacy }
        }
        // Owner decision (059): full-access agents get the script surface
        // when this host can run kernels; others the one-tool surface.
        BrowserToolSurface::Auto | BrowserToolSurface::Script => {
            if !runtime_carries_browser_command(record) { Surface::Legacy }
            else if runtime_carries_browser_script(record)
                && crate::browser_relay::owner::full_access(record, None)
                && crate::browser_relay::script::node().is_some() { Surface::Script }
            else { Surface::Command }
        }
    })
}

fn runtime_carries_browser_script(record: &crate::session::model::CutexSessionRecord) -> bool {
    if record.runtime_backend != crate::session::model::CutexSessionRuntimeBackend::ClaudeSubscription { return true; }
    record.claude_session.as_ref().is_some_and(|session| {
        crate::runtime::claude::adapter_features(&session.deployment.adapter_source)["browserScript"] == true
    })
}

fn runtime_carries_browser_command(record: &crate::session::model::CutexSessionRecord) -> bool {
    if record.runtime_backend != crate::session::model::CutexSessionRuntimeBackend::ClaudeSubscription { return true; }
    record.claude_session.as_ref().is_some_and(|session| {
        crate::runtime::claude::adapter_features(&session.deployment.adapter_source)["browserCommand"] == true
    })
}

pub fn browser_tools_for_record(record: &crate::session::model::CutexSessionRecord) -> bool {
    with_profiles(|store| browser_tools_for_record_in(record, store)).unwrap_or(false)
}

/// Sessions that may hold browser tools at all: Agent Bus agents and the
/// owner's own quick chats (owned sessions, `POST /v2/human/sessions`).
/// A quick chat gets the browser tools only, never the agent tools.
pub fn browser_eligible_session(record: &crate::session::model::CutexSessionRecord) -> bool {
    !crate::agent_management::agent_execution_blocked(&record) && (record.agent_enabled || record.is_owned_session())
}

/// [`browser_tools_for_record`] against an already loaded profile store:
/// an eligible session whose effective launch Profile opted in. Unknown or
/// deleted runtime identities and retired sessions fail closed.
pub fn browser_tools_for_record_in(
    record: &crate::session::model::CutexSessionRecord,
    profiles: &crate::profiles::model::AccountsStore,
) -> bool {
    if !browser_eligible_session(record) { return false; }
    crate::profiles::session_profile::effective(record, profiles).is_some_and(crate::profiles::settings_api::browser_tools)
}

/// Before spawn, use the reviewed selection rather than a previous occurrence's
/// binding or a default that may have changed since review.
pub fn cutex_mcp_enabled_for_launch(record: &crate::session::model::CutexSessionRecord, profile_id: &str) -> bool {
    if !record.is_owned_session() { return true; }
    let Ok(profiles) = crate::profiles::settings_api::load_store() else { return false; };
    let mut rows = profiles.accounts.iter().filter(|account| account.id == profile_id);
    let Some(account) = rows.next() else { return false; };
    rows.next().is_none() && owned_mcp_for_profile(record, account)
}

/// Whether a launch configures the `cutex` MCP server enabled: always for
/// agents; for an owned session (quick chat) only to serve its browser tools
/// or `web_search`.
pub fn cutex_mcp_enabled(record: &crate::session::model::CutexSessionRecord) -> bool {
    if !record.is_owned_session() { return true; }
    let Ok(profiles) = crate::profiles::settings_api::load_store() else { return false; };
    crate::profiles::session_profile::effective(record, &profiles)
        .is_some_and(|profile| owned_mcp_for_profile(record, profile))
}

fn owned_mcp_for_profile(record: &crate::session::model::CutexSessionRecord, profile: &crate::profiles::model::StoredAccount) -> bool {
    browser_eligible_session(record) && (crate::profiles::settings_api::browser_tools(profile)
        || (record.runtime_backend != crate::session::model::CutexSessionRuntimeBackend::ClaudeSubscription
            && crate::profiles::settings_api::search_tool(profile)))
}

fn session_record(cutex_session_id: &str) -> Option<crate::session::model::CutexSessionRecord> { crate::session::store::shared_session_row(cutex_session_id).ok()?.map(|record| (*record).clone())
}

/// Personal Assistants always receive delegation results asynchronously.
/// Other agents must have a Profile that explicitly enables `delegationWait`.
pub fn delegation_wait_enabled(cutex_session_id: &str) -> bool {
    let record = session_record(cutex_session_id);
    if crate::personal_assistants::host::assistant_session(cutex_session_id, record.as_ref()) {
        return false;
    }
    record
        .and_then(|record| record.profile)
        .and_then(|profile| crate::profiles::quota::find_profile(&profile).ok().flatten())
        .is_some_and(|account| crate::profiles::settings_api::delegation_wait(&account))
}

/// Pure role computation from the Agent Management store. r219: a session is
/// a Director iff some project's authority names it (no Task Service seat).
pub fn roles_from(
    snapshot: Option<&AgentManagementSnapshot>,
    cutex_session_id: &str,
) -> AgentRoles {
    let is = |candidate: &crate::role_revision::CutexSessionId| candidate.as_str() == cutex_session_id;
    AgentRoles {
        director: snapshot.is_some_and(|snapshot| {
            snapshot
                .projects
                .values()
                .any(|authority| is(&authority.authorized_director_session))
        }),
        operator: snapshot.is_some_and(|snapshot| {
            snapshot
                .operator_grants
                .values()
                .any(|grants| grants.keys().any(is))
        }),
        agent_created: snapshot.is_some_and(|snapshot| {
            snapshot.agents.values().any(|agent| {
                is(&agent.cutex_session_id)
                    && (agent.created_by_operator_session.is_some() || agent.created_by_director_session.is_some())
            })
        }),
    }
}

/// Load the stores and compute the roles of one durable session.
pub fn roles_for_session(cutex_session_id: &str) -> anyhow::Result<AgentRoles> {
    let snapshot = crate::agent_management::AgentManagementStore::open_default()?
        .snapshot_shared()
        .map_err(anyhow::Error::new)?;
    Ok(roles_from(Some(&snapshot), cutex_session_id))
}

/// Renamed tools an older facade still defines and lists when the toolset
/// allows them. The current facade never defines them (so never lists
/// them); `tools/call` still accepts them as hidden aliases. r214's
/// `document_read` (now `read_overlength_content`): drop in r216.
pub const LEGACY_ALLOWED: &[&str] = &[crate::asks::tools::DOCUMENT_READ];

/// `POST /api/mcp/v1/toolset` response body for a resolved caller.
pub fn toolset_response(cutex_session_id: &str, roles: AgentRoles) -> Value {
    catalog_policy(cutex_session_id, roles).listing(cutex_session_id)
}

/// Hash the inputs to projection, without enumerating or serializing tools on
/// each subscription wake. Full listings use the exact same policy snapshot.
#[derive(Serialize)]
pub(super) struct CatalogPolicy {
    roles: AgentRoles,
    assistant: AssistantTools,
    owned: bool,
    wait: bool,
    browser: Option<crate::agent_bus::mcp_browser::Surface>,
    search: bool,
    owner_notify_audience: String,
    notify_allowed: bool,
    owner_variables: bool,
    agenda: Option<crate::project_agendas::tools::Surface>,
}

pub(super) fn catalog_policy(cutex_session_id: &str, roles: AgentRoles) -> CatalogPolicy {
    let assistant = assistant_tools(cutex_session_id);
    let mut policy = CatalogPolicy {
        roles, assistant, owned: false, wait: false, browser: None, search: false,
        owner_notify_audience: String::new(), notify_allowed: false, owner_variables: false,
        agenda: None,
    };
    if let AssistantTools::Restricted(names) = &policy.assistant {
        if !names.is_empty() {
            policy.agenda = crate::project_agendas::tools::surface(cutex_session_id).filter(|scope| !scope.artifact_only);
        }
        return policy;
    }
    let record = session_record(cutex_session_id);
    policy.owned = record.as_ref().is_some_and(|record| record.is_owned_session());
    if let Some(record) = &record {
        if let Some((browser, search)) = with_profiles(|profiles| (
            browser_surface_for_record_in(record, profiles),
            crate::agent_bus::web_search::enabled_for_record_in(record, profiles),
        )) {
            policy.browser = browser;
            policy.search = search;
        }
    }
    if policy.owned {
        policy.roles = AgentRoles::default();
        return policy;
    }
    policy.wait = delegation_wait_enabled(cutex_session_id);
    let settings = crate::config::owner_notify::current();
    policy.notify_allowed = owner_notify_session_admits(roles, &settings, record.as_ref());
    policy.owner_notify_audience = settings.tool_audience;
    policy.owner_variables = crate::owner_variables::enabled(cutex_session_id);
    policy.agenda = crate::project_agendas::tools::surface(cutex_session_id).filter(|scope| {
        scope.artifact_only || roles.director || roles.operator || matches!(policy.assistant, AssistantTools::NormalAgent)
    });
    policy
}

impl CatalogPolicy {
    pub(super) fn listing(&self, cutex_session_id: &str) -> Value {
    if let AssistantTools::Restricted(names) = &self.assistant {
        let mut result=serde_json::json!({"ok":true,"cutex_session_id":cutex_session_id,"tools":names,"roles":self.roles});
        self.add_agenda_surface(&mut result);
        return result;
    }
    if self.owned {
        // Quick chat: browser tools / web_search only (or none); no roles,
        // no legacy aliases.
        let tools = owned_session_tools(self.browser, self.search);
        return serde_json::json!({
            "ok": true,
            "cutex_session_id": cutex_session_id,
            "roles": AgentRoles::default(),
            "tools": tools,
        });
    }
    let mut tools: Vec<&str> = tool_names_for_audience(self.roles, &self.owner_notify_audience, self.notify_allowed)
        .into_iter()
        .filter(|tool| self.wait || *tool != crate::asks::tools::DELEGATION_WAIT)
        .filter(|tool| !crate::agent_bus::mcp_browser::is_tool(tool) || self.browser.is_some_and(|surface| surface.tools().contains(tool)))
        .filter(|tool| self.browser.is_some() || *tool != crate::management::v2::file_data::TASK_FILE_READ_TOOL)
        .filter(|tool| self.search || !crate::agent_bus::web_search::is_tool(tool))
        .chain(LEGACY_ALLOWED.iter().copied())
        .collect();
    let normal_pa = matches!(self.assistant, AssistantTools::NormalAgent);
    if normal_pa {
        tools.extend(crate::personal_assistants::tools::ASSISTANT.iter().copied());
    }
    if registered_mcp_visible(Some(self.roles), normal_pa) && !tools.contains(&crate::launch::scoped_mcp::registered::AGENT_TOOL) {
        tools.push(crate::launch::scoped_mcp::registered::AGENT_TOOL);
    }
    if self.owner_variables {
        tools.push(crate::owner_variables::TOOL);
    }
    let mut result=serde_json::json!({
        "ok": true,
        "cutex_session_id": cutex_session_id,
        "roles": self.roles,
        "tools": tools,
    });
    self.add_agenda_surface(&mut result);
    result
}

fn add_agenda_surface(&self,result:&mut Value){
    if let Some(scope)=self.agenda{
        result["agendaSurface"]=serde_json::json!(scope);
        if let Some(names)=result["tools"].as_array_mut(){names.push(serde_json::json!(crate::project_agendas::tools::NAME));}
    }
}
}

// Classification is scoped to one listing. In particular, validating a
// normal PA's pinned runtime is needed only once to assemble that list.
#[derive(Serialize)]
enum AssistantTools {
    Ordinary,
    NormalAgent,
    Restricted(Vec<String>),
}

pub(crate) fn owner_variables_allowed(session: &str) -> bool {
    !matches!(assistant_tools(session), AssistantTools::Restricted(_))
}

fn assistant_tools(session: &str) -> AssistantTools {
    let record = match crate::session::store::shared_session_row(session) {
        Ok(record) => record,
        Err(_) => return AssistantTools::Restricted(Vec::new()),
    };
    match crate::personal_assistants::host::assistant_identity(session, record.as_deref()) {
        Some(false) => return AssistantTools::Ordinary,
        None => return AssistantTools::Restricted(Vec::new()),
        Some(true) => {}
    }
    let row = match crate::personal_assistants::Store::bound_session_for_listing(session) {
        Ok(row) if row.require_active().is_ok() => row,
        _ => return AssistantTools::Restricted(Vec::new()),
    };
    if row.runtime_policy.is_some() {
        return if record.as_deref().is_some_and(|record| {
            row.session_id.as_deref() == Some(record.cutex_session_id.as_str())
                && crate::personal_assistants::runtime_policy::validate_record(&row, record).is_ok()
        }) {
            AssistantTools::NormalAgent
        } else {
            AssistantTools::Restricted(Vec::new())
        };
    }
    AssistantTools::Restricted(restricted_pa_tool_names())
}

pub(crate) fn agenda_detach_hint_allowed(session: &str) -> bool {
    !matches!(assistant_tools(session), AssistantTools::Restricted(_))
}

fn restricted_pa_tool_names() -> Vec<String> {
    crate::personal_assistants::tools::ASSISTANT.iter().copied()
        .chain(std::iter::once(crate::launch::scoped_mcp::registered::AGENT_TOOL))
        .map(str::to_owned).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registered_mcp_is_discoverable_by_directors_and_personal_assistants() {
        let name = crate::launch::scoped_mcp::registered::AGENT_TOOL;
        let director = AgentRoles { director: true, ..AgentRoles::default() };
        let mut restricted = crate::agent_bus::mcp::tools();
        retain_tools(&mut restricted, &restricted_pa_tool_names());
        assert_eq!(restricted["tools"].as_array().unwrap().iter().filter(|tool| tool["name"] == name).count(), 1);
        retain_tools(&mut restricted, &[]);
        assert!(restricted["tools"].as_array().unwrap().is_empty());
        for (roles, pa, count) in [(Some(director), false, 1), (Some(AgentRoles::default()), false, 0),
                                   (None, false, 0), (None, true, 1), (Some(director), true, 1)] {
            let mut list = crate::agent_bus::mcp::tools();
            project_registered_mcp(&mut list, roles, pa);
            assert_eq!(list["tools"].as_array().unwrap().iter().filter(|tool| tool["name"] == name).count(), count);
        }
    }
    #[test]
    fn delegation_wait_defaults_off_for_all_profile_kinds_and_missing_session() {
        use crate::profiles::settings_api::delegation_wait;

        for kind in ["codex", "claude", "dsh", "kimi", "antigravity"] {
            let mut account: crate::profiles::model::StoredAccount =
                serde_json::from_value(serde_json::json!({"id": "wait", "name": "Wait", "cli_kind": kind})).unwrap();
            assert!(!delegation_wait(&account), "{kind}");
            account.options.delegation_wait = Some(true);
            assert!(delegation_wait(&account), "{kind}");
            account.options.delegation_wait = Some(false);
            assert!(!delegation_wait(&account), "{kind}");
        }
        assert!(!delegation_wait_enabled("cutex.missing-wait-session"));
    }

    fn with_codex_wait_session(profile: Option<&str>, check: impl FnOnce(&str)) {
        use crate::config::instance::{scoped_test_selection, Selection};
        use crate::session::model::{CutexSessionRuntimeBackend, CutexSessionStore};

        let path = std::env::temp_dir().join(format!("wait-profile-toolset-{}", uuid::Uuid::new_v4()));
        let scope = scoped_test_selection(Selection::Custom(path.clone()));
        let mut record = quick_chat_record();
        record.explicit_launch = None;
        record.agent_enabled = true;
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        record.profile = profile.map(str::to_owned);
        assert_eq!(record.runtime_backend, CutexSessionRuntimeBackend::Host);
        let id = record.cutex_session_id.clone();
        let mut sessions = CutexSessionStore::default();
        sessions.sessions.insert(id.clone(), record);
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
        assert_eq!(session_record(&id).unwrap().profile.as_deref(), profile);
        check(&id);
        drop(scope);
        let _ = std::fs::remove_dir_all(path);
    }

    #[test]
    fn codex_without_a_profile_hides_wait_even_when_the_global_default_opts_in() {
        with_codex_wait_session(None, |id| {
            let mut store = profiles(true);
            store.accounts[0].options.delegation_wait = Some(true);
            crate::profiles::store::save_store(&store).unwrap();
            let mut config = crate::config::store::load_codez_config_checked().unwrap();
            config.default_profile = Some("Browsing".into());
            crate::config::store::save_codez_config(&config).unwrap();

            assert!(!delegation_wait_enabled(id));
            assert!(!toolset_response(id, AgentRoles::default()).to_string().contains("delegation_wait"));
        });
    }

    #[test]
    fn codex_with_a_renamed_or_deleted_profile_hides_wait() {
        with_codex_wait_session(Some("Browsing"), |id| {
            let mut store = profiles(true);
            store.accounts[0].options.delegation_wait = Some(true);
            crate::profiles::store::save_store(&store).unwrap();
            assert!(delegation_wait_enabled(id));
            assert!(toolset_response(id, AgentRoles::default()).to_string().contains("delegation_wait"));

            store.accounts[0].name = "Renamed".into();
            crate::profiles::store::save_store(&store).unwrap();
            assert!(!delegation_wait_enabled(id), "renamed Profile no longer matches the saved name");
            assert!(!toolset_response(id, AgentRoles::default()).to_string().contains("delegation_wait"));

            store.accounts.clear();
            crate::profiles::store::save_store(&store).unwrap();
            assert!(!delegation_wait_enabled(id), "deleted Profile no longer matches");
            assert!(!toolset_response(id, AgentRoles::default()).to_string().contains("delegation_wait"));
        });
    }

    #[test]
    fn browser_tools_missing_profile_fail_closed_for_both_runtimes() {
        assert!(!browser_tools_enabled("cutex.browser-missing"));
        for runtime in [crate::asks::tools::ToolRuntime::Codex,crate::asks::tools::ToolRuntime::Claude] {
            let mut listed=crate::agent_bus::mcp::tools_for(runtime,true);
            assert_eq!(listed["tools"].as_array().unwrap().iter().filter(|t| t["name"].as_str().is_some_and(crate::agent_bus::mcp_browser::is_tool)).count(),crate::agent_bus::mcp_browser::TOOLS.len()+3,"all surfaces defined");
            crate::agent_bus::mcp_browser::filter_listing(&mut listed,None);
            assert_eq!(listed["tools"].as_array().unwrap().iter().filter(|t| t["name"].as_str().is_some_and(crate::agent_bus::mcp_browser::is_tool)).count(),0);
        }
    }

    fn quick_chat_record() -> crate::session::model::CutexSessionRecord {
        let mut record = crate::session::model::CutexSessionRecord::new_at(
            "cutex.quick-browser".into(),
            Some("018e0000-0000-7000-8000-0000b0009ae6".into()),
            "host".into(),
            "/tmp".into(),
            Some("Browsing".into()),
            "2026-10-14T00:00:00Z".into(),
        )
        .unwrap();
        record.explicit_launch = Some(crate::agent_management::ExplicitLaunchContract {
            version: 999,
            migration_action_id: None,
            native_id: "018e0000-0000-7000-8000-0000b0009ae6".into(),
            native_home: "/unavailable".into(),
            bundle_manifest: "/unavailable/bundle".into(),
            bundle_sha256: crate::role_revision::Sha256::new("a".repeat(64)).unwrap(),
        });
        assert!(record.is_owned_session());
        record
    }

    fn profiles(browser: bool) -> crate::profiles::model::AccountsStore {
        let mut store = crate::profiles::model::AccountsStore::default();
        store.accounts.push(serde_json::from_value(serde_json::json!({
            "id": "browsing-id", "name": "Browsing", "browser_tools": browser,
        })).expect("minimal stored account"));
        store
    }

    #[test]
    fn quick_chats_get_browser_tools_when_their_profile_opts_in() {
        use crate::session::model::{CutexSessionArchiveState, CutexSessionRuntimeBackend};
        let on = profiles(true);
        let off = profiles(false);
        // Codex quick chat (owned explicit launch) and Claude quick chat.
        let codex = quick_chat_record();
        let mut claude = quick_chat_record();
        claude.explicit_launch = None;
        claude.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        assert!(claude.is_owned_session());
        for record in [&codex, &claude] {
            assert!(browser_eligible_session(record));
            assert!(browser_tools_for_record_in(record, &on));
            assert!(!browser_tools_for_record_in(record, &off));
            // Fail closed: missing profile, unknown profile, retired chat.
            let mut missing = record.clone();
            missing.profile = None;
            assert!(!browser_tools_for_record_in(&missing, &on));
            let mut unknown = record.clone();
            unknown.profile = Some("Deleted".into());
            assert!(!browser_tools_for_record_in(&unknown, &on));
            let mut retired = record.clone();
            retired.archive_state = CutexSessionArchiveState::Retired;
            assert!(!browser_eligible_session(&retired) && !browser_tools_for_record_in(&retired, &on));
        }
        // Agents keep the old rule; a local-only session with a formal
        // name is neither an agent nor a quick chat.
        let mut agent = codex.clone();
        agent.agent_enabled = true;
        assert!(!agent.is_owned_session() && browser_tools_for_record_in(&agent, &on));
        let mut named = codex.clone();
        named.formal_agent_name = Some("Worker".into());
        assert!(!browser_eligible_session(&named) && !browser_tools_for_record_in(&named, &on));
    }

    /// Design 059: one surface per session from the profile's choice; a
    /// Claude adapter without `browserCommand` keeps the legacy tools.
    #[test]
    fn browser_surface_follows_profile_choice_and_runtime_support() {
        use crate::agent_bus::mcp_browser::Surface;
        use crate::profiles::model::BrowserToolSurface;
        use crate::session::model::CutexSessionRuntimeBackend;
        let codex = quick_chat_record();
        let mut claude = quick_chat_record();
        claude.explicit_launch = None;
        claude.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        let mut store = profiles(true);
        assert_eq!(browser_surface_for_record_in(&codex, &store), Some(Surface::Command), "auto");
        assert_eq!(browser_surface_for_record_in(&claude, &store), Some(Surface::Legacy), "no claude_session: no declared support");
        store.accounts[0].browser_tool_surface = BrowserToolSurface::Legacy;
        assert_eq!(browser_surface_for_record_in(&codex, &store), Some(Surface::Legacy));
        store.accounts[0].browser_tool_surface = BrowserToolSurface::Command;
        assert_eq!(browser_surface_for_record_in(&codex, &store), Some(Surface::Command));
        assert_eq!(browser_surface_for_record_in(&claude, &store), Some(Surface::Legacy));
        assert_eq!(browser_surface_for_record_in(&codex, &profiles(false)), None);
        // Auto/script: full access + a supported Node on this host → scripts.
        let mut full = codex.clone();
        full.sandbox_mode = Some("danger-full-access".into());
        full.approval_policy = Some("never".into());
        let scripts = if crate::browser_relay::script::node().is_some() { Surface::Script } else { Surface::Command };
        assert_eq!(browser_surface_for_record_in(&full, &store), Some(Surface::Command), "command stays command");
        store.accounts[0].browser_tool_surface = BrowserToolSurface::Script;
        assert_eq!(browser_surface_for_record_in(&full, &store), Some(scripts));
        assert_eq!(browser_surface_for_record_in(&codex, &store), Some(Surface::Command), "not full access");
        assert_eq!(browser_surface_for_record_in(&full, &profiles(true)), Some(scripts), "auto");
        let mut full_claude = claude.clone();
        full_claude.sandbox_mode = full.sandbox_mode.clone();
        full_claude.approval_policy = full.approval_policy.clone();
        assert_eq!(browser_surface_for_record_in(&full_claude, &store), Some(Surface::Legacy), "no declared support");
        store.accounts[0].browser_tool_surface = BrowserToolSurface::Command;
        // Stored only when not auto: older binaries read the store unchanged.
        let auto = serde_json::to_value(&profiles(true).accounts[0]).unwrap();
        assert!(auto.get("browser_tool_surface").is_none());
        let legacy = serde_json::to_value(&store.accounts[0]).unwrap();
        assert_eq!(legacy["browser_tool_surface"], "command");
    }

    #[test]
    fn quick_chat_toolset_and_listing_hold_only_browser_tools() {
        use crate::config::instance::{set_test_selection, Selection};
        let previous = crate::config::instance::selected().unwrap();
        let path = std::env::temp_dir().join(format!("quick-chat-toolset-{}", uuid::Uuid::new_v4()));
        set_test_selection(Selection::Custom(path.clone()));
        let record = quick_chat_record();
        let id = record.cutex_session_id.clone();
        let mut sessions = crate::session::model::CutexSessionStore::default();
        sessions.sessions.insert(id.clone(), record.clone());
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
        // Auto surface on a Codex quick chat exposes browser and task file reads.
        let browser: Vec<&str> = vec![
            crate::agent_bus::mcp_browser::COMMAND,
            crate::management::v2::file_data::TASK_FILE_READ_TOOL,
        ];
        let names = |list: &Value| -> Vec<String> {
            list["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap().to_string()).collect()
        };
        for (opted_in, expected) in [(true, browser.clone()), (false, Vec::new())] {
            crate::profiles::store::save_store(&profiles(opted_in)).unwrap();
            assert_eq!(browser_tools_enabled(&id), opted_in);
            assert_eq!(cutex_mcp_enabled(&record), opted_in, "launch enables the cutex server only for browser tools");
            let toolset = toolset_response(&id, AgentRoles::default());
            assert_eq!(toolset["tools"], serde_json::json!(expected), "Codex toolset, opt-in {opted_in}");
            // Claude descriptor (launch-time listing).
            assert_eq!(names(&tools_list_for_session(&id)), expected, "Claude listing, opt-in {opted_in}");
        }
        set_test_selection(previous);
        let _ = std::fs::remove_dir_all(path);
    }

    #[test]
    fn inherited_default_profile_tools_match_listing_mcp_and_explicit_opt_out() {
        use crate::config::instance::{set_test_selection, Selection};
        let previous=crate::config::instance::selected().unwrap();
        let path=std::env::temp_dir().join(format!("default-profile-tools-{}",uuid::Uuid::new_v4()));
        set_test_selection(Selection::Custom(path.clone()));
        let mut config=crate::config::store::load_codez_config_checked().unwrap();
        config.default_profile=Some("Browsing".into());
        crate::config::store::save_codez_config(&config).unwrap();
        let mut store=profiles(true);
        store.accounts[0].source=Some("api-key".into());
        store.accounts[0].search_tool=true;
        let mut disabled=store.accounts[0].clone();
        disabled.id="off-id".into(); disabled.name="Disabled".into(); disabled.browser_tools=false; disabled.search_tool=false;
        store.accounts.push(disabled);
        crate::profiles::store::save_store(&store).unwrap();
        let mut quick=quick_chat_record(); quick.profile=None;
        let mut agent=quick.clone(); agent.cutex_session_id="cutex.default-no-project".into(); agent.agent_enabled=true;
        agent.agent_groups.clear(); agent.registration_class=crate::agent_bus::model::AgentRegistrationClass::Persistent;
        let mut sessions=crate::session::model::CutexSessionStore::default();
        for record in [&quick,&agent] { sessions.sessions.insert(record.cutex_session_id.clone(),record.clone()); }
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
        for record in [&quick,&agent] {
            assert!(browser_tools_for_record_in(record,&store));
            assert!(crate::agent_bus::web_search::enabled_for_record_in(record,&store));
            assert!(cutex_mcp_enabled(record));
            let listing=tools_list_for_session(&record.cutex_session_id);
            let tools=listing["tools"].as_array().unwrap();
            assert!(tools.iter().any(|tool|tool["name"]=="web_search"));
            // Auto surface (design 059): Claude without a declared adapter keeps the legacy tools.
            let surface = browser_surface_for_record_in(record, &store).unwrap();
            for name in surface.tools() { assert!(tools.iter().any(|tool|tool["name"]==*name),"{name}"); }
            assert_eq!(tools.iter().filter(|tool|tool["name"].as_str().is_some_and(crate::agent_bus::mcp_browser::is_tool)).count(), surface.tools().len());
            let mut opted_out=record.clone(); opted_out.profile=Some("Disabled".into());
            assert!(!browser_tools_for_record_in(&opted_out,&store));
            assert!(!crate::agent_bus::web_search::enabled_for_record_in(&opted_out,&store));
            if opted_out.is_owned_session() { assert!(!cutex_mcp_enabled(&opted_out)); }
            sessions.sessions.insert(opted_out.cutex_session_id.clone(),opted_out.clone());
            crate::session::store::save_cutex_session_store(&sessions).unwrap();
            let denied=tools_list_for_session(&opted_out.cutex_session_id);
            assert!(!denied["tools"].as_array().unwrap().iter().any(|tool|tool["name"]=="web_search"
                || tool["name"].as_str().is_some_and(crate::agent_bus::mcp_browser::is_tool)));
        }
        assert!(cutex_mcp_enabled_for_launch(&quick,"browsing-id"));
        assert!(!cutex_mcp_enabled_for_launch(&quick,"off-id"));
        assert!(!cutex_mcp_enabled_for_launch(&quick,"missing-id"));
        let mut running=quick.clone();
        running.app_server_runtime=Some(serde_json::from_value(serde_json::json!({
            "transport":"loopback_web_socket","endpoint":"ws://127.0.0.1:1","pid":1,"runtime_dir":"/tmp",
            "launched_profile_id":"browsing-id","launched_profile":"old-name",
            "diagnostic_journal_path":"/tmp/log","schema_version":"test","schema_sha256":"a".repeat(64),"started_at":"2026-10-24T00:00:00Z",
        })).unwrap());
        config.default_profile=Some("Disabled".into());
        crate::config::store::save_codez_config(&config).unwrap();
        assert!(browser_tools_for_record_in(&running,&store));
        assert!(crate::agent_bus::web_search::enabled_for_record_in(&running,&store));
        assert!(cutex_mcp_enabled(&running));
        running.app_server_runtime.as_mut().unwrap().launched_profile_id=Some("off-id".into());
        running.profile=Some("Browsing".into());
        assert!(!browser_tools_for_record_in(&running,&store));
        assert!(!crate::agent_bus::web_search::enabled_for_record_in(&running,&store));
        assert!(!cutex_mcp_enabled(&running));
        assert!(cutex_mcp_enabled_for_launch(&running,"browsing-id"),"new launch uses reviewed selection, not stale occurrence");
        running.app_server_runtime.as_mut().unwrap().launched_profile_id=Some("missing-id".into());
        assert!(!browser_tools_for_record_in(&running,&store));
        assert!(!crate::agent_bus::web_search::enabled_for_record_in(&running,&store));
        set_test_selection(previous);
        let _=std::fs::remove_dir_all(path);
    }

    #[test]
    fn web_search_is_listed_only_for_a_profile_with_search_tool() {
        use crate::config::instance::{set_test_selection, Selection};
        let previous = crate::config::instance::selected().unwrap();
        let path = std::env::temp_dir().join(format!("web-search-toolset-{}", uuid::Uuid::new_v4()));
        set_test_selection(Selection::Custom(path.clone()));
        let quick = quick_chat_record();
        let mut agent = quick.clone();
        agent.cutex_session_id = "cutex.web-search-agent".into();
        agent.agent_enabled = true;
        let mut sessions = crate::session::model::CutexSessionStore::default();
        sessions.sessions.insert(quick.cutex_session_id.clone(), quick.clone());
        sessions.sessions.insert(agent.cutex_session_id.clone(), agent.clone());
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
        let names = |list: &Value| -> Vec<String> {
            list["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap().to_string()).collect()
        };
        for search in [true, false] {
            let mut store = crate::profiles::model::AccountsStore::default();
            store.accounts.push(serde_json::from_value(serde_json::json!({
                "id": "browsing-id", "name": "Browsing", "source": "api-key", "search_tool": search, "browser_tools": false,
            })).unwrap());
            crate::profiles::store::save_store(&store).unwrap();
            assert_eq!(search_tool_enabled(&agent.cutex_session_id), search);
            // Agent: Codex toolset and the launch-time listing.
            let toolset = toolset_response(&agent.cutex_session_id, AgentRoles::default());
            let tools: Vec<&str> = toolset["tools"].as_array().unwrap().iter().map(|t| t.as_str().unwrap()).collect();
            assert_eq!(tools.contains(&"web_search"), search, "agent toolset");
            assert!(!tools.iter().any(|tool| crate::agent_bus::mcp_browser::is_tool(tool)), "browser stays off");
            assert_eq!(names(&tools_list_for_session(&agent.cutex_session_id)).contains(&"web_search".to_string()), search);
            // Quick chat: web_search alone enables the cutex MCP server.
            let quick_tools = toolset_response(&quick.cutex_session_id, AgentRoles::default());
            let expected = if search { serde_json::json!(["web_search"]) } else { serde_json::json!([]) };
            assert_eq!(quick_tools["tools"], expected);
            assert_eq!(names(&tools_list_for_session(&quick.cutex_session_id)), if search { vec!["web_search".to_string()] } else { Vec::new() });
            assert_eq!(cutex_mcp_enabled(&quick), search);
        }
        set_test_selection(previous);
        let _ = std::fs::remove_dir_all(path);
    }

    #[test]
    fn every_defined_tool_has_exactly_one_rule() {
        let defined = crate::agent_bus::mcp::tools();
        let names: Vec<&str> = defined["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        for name in &names {
            assert_eq!(
                CUTEX_TOOL_RULES.iter().filter(|rule| rule.tool == *name).count(),
                1,
                "{name} needs exactly one rule in CUTEX_TOOL_RULES"
            );
        }
        for rule in CUTEX_TOOL_RULES {
            assert!(names.contains(&rule.tool), "rule for undefined tool {}", rule.tool);
        }
        // Renamed tools stay callable and allowed for older facades, but
        // this facade neither defines nor lists them.
        for legacy in LEGACY_ALLOWED {
            assert!(!names.contains(legacy) && audience(legacy).is_none(), "{legacy}");
            assert!(crate::asks::tools::is_tool(legacy), "{legacy} still callable");
        }
    }

    #[test]
    fn members_do_not_see_director_tools() {
        let member = tool_names_for(AgentRoles::default());
        let management = [
            "agent_create",
            "agent_archive",
            "member_runtime",
            "member_replace",
        ];
        for hidden in management {
            assert!(!member.contains(&hidden), "{hidden}");
        }
        for everyone in ["alarm_set", "alarm_list", "alarm_cancel", "service_register", "service_list", "artifact_archive"] {
            assert!(member.contains(&everyone), "{everyone}");
        }
        let operator = tool_names_for(AgentRoles { operator: true, ..AgentRoles::default() });
        for tool in management {
            assert!(operator.contains(&tool), "{tool}");
        }
        let director = tool_names_for(AgentRoles { director: true, ..AgentRoles::default() });
        for tool in management {
            assert!(director.contains(&tool), "{tool}");
        }
        for tool in ["agent_pause", "agent_resume"] {
            assert!(!member.contains(&tool), "{tool}");
            assert!(!operator.contains(&tool), "{tool}");
            assert!(director.contains(&tool), "{tool}");
        }
        // r219: director_rotate was removed; no role lists it.
        assert!(audience("director_rotate").is_none());
        assert!(!director.contains(&"director_rotate"));
    }

    #[test]
    fn retain_tools_filters_a_tools_list() {
        let mut list = crate::agent_bus::mcp::tools();
        retain_tools(&mut list, &["alarm_set".to_string(), "service_list".to_string()]);
        let names: Vec<_> = list["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(names, vec!["alarm_set", "service_list"]);
    }

    #[test]
    fn roles_come_from_project_authority_and_operator_grants() {
        let director = "cutex.00000000-0000-0000-0000-00000000000d";
        let operator = "cutex.00000000-0000-0000-0000-00000000000e";
        let successor = "cutex.00000000-0000-0000-0000-00000000000f";
        let member = "cutex.00000000-0000-0000-0000-000000000001";
        let snapshot: AgentManagementSnapshot = serde_json::from_value(serde_json::json!({
            "schema": "cutex/agent-management-store/v1",
            "store_revision": 1,
            "projects": {"alpha": {"project_id": "alpha", "authorized_director_session": director,
                "authority_epoch": 1, "updated_at": "2026-10-07T00:00:00Z"}},
            "operator_grants": {"alpha": {operator: {"project_id": "alpha",
                "operator_cutex_session_id": operator, "grant_revision": 1,
                "granted_at": "2026-10-07T00:00:00Z", "granted_by_primary_director_session": director}}},
            "agents": {},
            "actions": {"rotate-1": {"action_id": "rotate-1", "request_sha256": "a".repeat(64),
                "operation": "director_rotate", "project_id": "alpha", "caller_cutex_session": director,
                "phase": "online", "known_successor_cutex_session": successor,
                "created_at": "2026-10-07T00:00:00Z", "updated_at": "2026-10-07T00:00:00Z"}},
            "authority_receipts": {},
            "failure_events": {},
        }))
        .unwrap();
        let roles = |session| roles_from(Some(&snapshot), session);
        assert!(roles(director).director);
        assert!(roles(operator).operator && !roles(operator).director);
        // r219: a legacy in-flight director_rotate still decodes but no
        // longer makes its successor a Director.
        assert_eq!(roles(successor), AgentRoles::default());
        assert_eq!(roles(member), AgentRoles::default());
        assert_eq!(roles_from(None, director), AgentRoles::default());
    }

    #[test]
    fn owner_notify_goes_to_directors_and_owner_created_agents() {
        let owner_created = AgentRoles::default();
        let child = AgentRoles { agent_created: true, ..AgentRoles::default() };
        let director_child = AgentRoles { director: true, agent_created: true, ..AgentRoles::default() };
        let list = |roles, audience| tool_names_for_audience(roles, audience, owner_notify_admits(roles, audience));
        let has = |roles, audience| list(roles, audience).contains(&"owner_notify");
        assert!(has(owner_created, "ownerFacing"));
        assert!(!has(child, "ownerFacing"));
        assert!(has(director_child, "ownerFacing"));
        assert!(tool_names_for(owner_created).contains(&"owner_notify"));
        assert!(has(child, "everyone"));
        assert!(!has(owner_created, "directors") && has(director_child, "directors"));
        assert!(!has(director_child, "none"));
        // owner_pin / owner_pins follow the same knob; other tools do not depend on it.
        assert!(has(owner_created, "ownerFacing") && tool_names_for(owner_created).contains(&"owner_pin") && !tool_names_for(child).contains(&"owner_pins"));
        assert_eq!(
            list(child, "none").len() + 3,
            list(child, "everyone").len()
        );
    }
}

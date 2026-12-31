//! Narrow outbound MCP protocol adapter. Authority and receipts remain in Cutex.
use crate::platform::lock_accounting::checked_operation;
use crate::role_revision::RuntimeAgentId;
use anyhow::{bail, Context};
use serde_json::{json, Value};

#[path = "mcp_list.rs"]
pub(crate) mod list;
#[path = "mcp_management.rs"]
mod management;
#[path = "mcp_services.rs"]
mod services;
#[path = "mcp_result.rs"]
mod result_projection;
#[path = "mcp_account.rs"]
pub(crate) mod account;
#[path = "mcp_tool_catalog.rs"]
mod tool_catalog;
pub(crate) use tool_catalog::ToolCatalog;
#[path = "action_receipts.rs"]
pub mod action_receipts;
#[path = "archive_mcp.rs"]
pub mod archive_mcp;

pub const THREAD_HEADER: &str = "x-cutex-mcp-thread-id";
pub const GENERATION_HEADER: &str = "x-cutex-mcp-generation";

/// Notes are separate MCP text, never extra fields in a strict business
/// receipt. Its JSON text stays byte-for-byte the ordinary serialization.
fn result_with_name_notes(mut result: Value, failed: bool, notes: &[crate::agent_names::RenameNote]) -> Value {
    let mut content = Vec::new();
    let object = result.as_object_mut();
    let (read, send, publish) = object.map(|fields| (
        fields.remove("versionNotice"), fields.remove("artifactVersionNotices"), fields.remove("artifactPublishNotice")))
        .unwrap_or_default();
    if let Some(text) = read.as_ref().and_then(Value::as_str) {
        content.push(json!({"type":"text","text":text}));
    }
    content.push(json!({"type":"text","text":result.to_string()}));
    if let Some(text) = publish.as_ref().and_then(Value::as_str) {
        content.push(json!({"type":"text","text":text}));
    }
    if let Some(lines) = send.as_ref().and_then(Value::as_array) {
        let text = lines.iter().filter_map(Value::as_str).collect::<Vec<_>>().join("\n");
        if !text.is_empty() { content.push(json!({"type":"text","text":text})); }
    }
    if !notes.is_empty() {
        content.push(json!({"type":"text","text":notes.iter().map(|note|note.text()).collect::<Vec<_>>().join("\n")}));
    }
    json!({"isError":failed,"content":content})
}

#[cfg(test)]
#[test]
fn artifact_notices_do_not_change_the_business_receipt_or_content() {
    let value = result_with_name_notes(json!({
        "ok": true, "text": "original bytes", "versionNotice": "Read note",
        "artifactVersionNotices": ["Send note"], "artifactPublishNotice": "Publish note"
    }), false, &[]);
    let content = value["content"].as_array().unwrap();
    assert_eq!(content.len(), 4);
    assert_eq!(content[0]["text"], "Read note");
    let payload: Value = serde_json::from_str(content[1]["text"].as_str().unwrap()).unwrap();
    assert_eq!(payload, json!({"ok": true,"text":"original bytes"}));
    assert_eq!(content[2]["text"], "Publish note");
    assert_eq!(content[3]["text"], "Send note");
}

#[derive(Clone, Debug)]
pub struct CallerFence {
    pub thread_id: String,
    pub generation: u64,
}

/// A refusal decided before anything was sent, with a model-facing code.
#[derive(Debug)]
struct ToolRefusal {
    code: &'static str,
    detail: String,
}

impl std::fmt::Display for ToolRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.detail)
    }
}

const OUTCOME_UNKNOWN_DETAIL: &str = "The request may or may not have taken effect: the Agent Bus answer was lost. Retrying the same call with the same action_id / alarm_id is deduplicated; otherwise check first (agent_list, alarm_list, service_list) before repeating it.";

/// Model-facing result for a tool call that failed before a Bus answer:
/// `no_write` when nothing was sent (fix the arguments or retry later),
/// `response_uncertain` when the outcome is unknown. Transport diagnostics
/// are never shown.
fn call_failure(error: &anyhow::Error) -> Value {
    if let Some(refusal) = error.downcast_ref::<ToolRefusal>() {
        return json!({"ok":false,"status":"no_write","code":refusal.code,"detail":refusal.detail});
    }
    if error
        .downcast_ref::<crate::agent_bus::client::BusUnreachable>()
        .is_some()
    {
        return json!({"ok":false,"status":"no_write","code":"bus_unavailable",
            "detail":"Nothing was sent: the local cutex Agent Bus is not reachable. Retry later; repeating the same call is safe."});
    }
    if error
        .downcast_ref::<crate::agent_bus::client::ResponseUncertain>()
        .is_some()
    {
        return json!({"ok":false,"status":"response_uncertain","code":"outcome_unknown","detail":OUTCOME_UNKNOWN_DETAIL});
    }
    let detail: String = format!("Nothing was sent: fix the arguments and retry. {error:#}")
        .chars()
        .take(600)
        .collect();
    json!({"ok":false,"status":"no_write","code":"invalid_arguments","detail":detail})
}

fn action_reply(action_id: &str, result: anyhow::Result<Value>) -> Value {
    let mut value = match result {
        Ok(value) => normalize_bus_rejection(value),
        Err(error) => call_failure(&error),
    };
    if let Some(object) = value.as_object_mut() {
        object.entry("action_id").or_insert_with(|| json!(action_id));
        if object.get("status").and_then(Value::as_str) == Some("response_uncertain") {
            object.insert("outcomeUnknown".into(), json!(true));
        }
    }
    value
}

/// Turn a raw Bus HTTP rejection (`{http_status, error}`) into the same
/// shape: 4xx means nothing was done, 5xx/408 means the outcome is unknown.
fn normalize_bus_rejection(result: Value) -> Value {
    let Some(status) = result["http_status"].as_u64() else {
        return result;
    };
    if status >= 500 || status == 408 {
        return json!({"ok":false,"status":"response_uncertain","code":"outcome_unknown","detail":OUTCOME_UNKNOWN_DETAIL});
    }
    let error = &result["error"];
    // Some control routes wrap the business error inside the HTTP body.
    let error = if error["code"].is_null() && error["error"]["code"].is_string() {
        &error["error"]
    } else {
        error
    };
    let code = ["code", "error"]
        .iter()
        .find_map(|key| error[*key].as_str())
        .filter(|code| {
            !code.is_empty()
                && code.len() <= 64
                && code
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        })
        .unwrap_or("rejected");
    let detail: String = ["message", "detail"]
        .iter()
        .find_map(|key| error[*key].as_str())
        .unwrap_or("The Agent Bus rejected the request.")
        .chars()
        .take(1000)
        .collect();
    let mut normalized = json!({"ok":false,"status":"no_write","code":code,"http_status":status,
        "detail":format!("Nothing was done: {detail}")});
    if status == 409 && matches!(code, "pin_revision_conflict" | "revision_conflict") {
        if let Some(revision) = error["details"]["currentRevision"].as_u64()
            .filter(|revision| *revision <= crate::role_revision::MAX_JSON_SAFE_INTEGER)
        {
            normalized["currentRevision"] = json!(revision);
        }
    }
    normalized
}

/// The short-ID preflight is read-only: a raw Bus rejection gets the usual
/// shape, and even a 5xx/408 means nothing was written (the tool itself was
/// never called), so it is never reported as an uncertain outcome.
fn preflight_rejection(result: Value) -> Value {
    if result.get("http_status").is_none() {
        return result;
    }
    let mut normalized = normalize_bus_rejection(result);
    if normalized["status"] == "response_uncertain" {
        normalized = json!({"ok":false,"status":"no_write","code":"id_resolution_unavailable",
            "detail":"Nothing was done: the Agent Bus could not resolve the IDs in this call. Retry shortly."});
    }
    normalized
}

fn tool_is_listed(toolset: &Value, name: &str) -> bool {
    toolset["ok"] == true
        && toolset["tools"].as_array().is_some_and(|tools| {
            tools.iter().any(|tool| tool.as_str() == Some(name))
        })
}

fn fetch_listing(port: u16, token: &str, runtime: &RuntimeAgentId) -> Option<Value> {
    for _ in 0..2 {
        let Ok(toolset) = crate::agent_bus::client::fetch_mcp_toolset(port, token, runtime) else {
            continue;
        };
        if toolset["ok"] == true && toolset["tools"].is_array() {
            return Some(toolset);
        }
    }
    None
}

fn catalog_state(toolset: &Value) -> Value {
    json!({
        "catalogRevision": toolset["catalogRevision"],
        "maintenanceGrantRevision": toolset["maintenanceGrantRevision"],
    })
}

/// `tools/list` for this agent: only the tools its live roles admit.
fn listed_tools(toolset: Option<&Value>) -> Value {
    if let Some(toolset) = toolset {
        if let Some(names) = toolset["tools"].as_array() {
            let allowed: Vec<String> = names
                .iter()
                .filter_map(|name| name.as_str().map(str::to_string))
                .collect();
            // This server lists for Codex runtimes (Claude reads its
            // descriptor); the toolset omits delegation_wait when the
            // profile turned it off, and the descriptions follow.
            let wait = allowed.iter().any(|name| name == crate::asks::tools::DELEGATION_WAIT);
            let mut list = tools_for(crate::asks::tools::ToolRuntime::Codex, wait);
            if let Some(tools) = list["tools"].as_array_mut() {
                tools.extend(crate::maintenance::mcp::definitions());
                #[cfg(feature = "external-subagents")]
                tools.extend(crate::external_subagents::tools::definitions());
                if allowed.iter().any(|name| name == crate::owner_variables::TOOL) {
                    tools.push(crate::owner_variables::tool_definition());
                }
            }
            crate::agent_bus::tool_policy::retain_tools(&mut list, &allowed);
            if let Some(scope)=toolset.get("agendaSurface").and_then(|v|serde_json::from_value(v.clone()).ok()){
                crate::project_agendas::tools::project_listing(&mut list,scope);
            }
            list["_meta"] = json!({"cutex.dev/roleCatalogV1": true});
            if let Some(revision) = toolset["catalogRevision"].as_str() {
                list["_meta"]["cutex.dev/catalogRevision"] = json!(revision);
            }
            if let Some(revision) = toolset["maintenanceGrantRevision"].as_u64() {
                list["_meta"]["cutex.dev/maintenanceGrantRevision"] = json!(revision);
            }
            return list;
        }
    }
    // A transient failure cannot reveal a tool requiring an established role.
    let mut list = tools_for(crate::asks::tools::ToolRuntime::Codex, false);
    super::tool_policy::remove_project_role_tools(&mut list);
    super::mcp_browser::filter_listing(&mut list, None);
    super::tool_policy::retain_tools_except(&mut list, &[crate::management::v2::file_data::TASK_FILE_READ_TOOL]);
    crate::agent_bus::tool_policy::retain_tools_except(&mut list, crate::personal_assistants::tools::ASSISTANT);
    crate::agent_bus::tool_policy::retain_tools_except(&mut list, crate::personal_assistants::tools::DIRECTOR);
    crate::agent_bus::tool_policy::retain_tools_except(&mut list, &[super::web_search::TOOL, crate::launch::scoped_mcp::registered::AGENT_TOOL, crate::owner_notify::tool::OWNER_NOTIFY]);
    list
}

const ALARM_SET: &str = "alarm_set";
const ALARM_LIST: &str = "alarm_list";
const ALARM_CANCEL: &str = "alarm_cancel";
const SCHEDULE_LIST: &str = "schedule_list"; // r290 P5 own-target read only.

pub fn tools() -> Value {
    let mut tools = crate::agent_bus::alarms::tools();
    tools.extend(crate::personal_assistants::tools::definitions());
    tools.push(crate::profile_quota_agents::tool()); // r290 P12.
    tools.extend(crate::schedules::runtime::agent_tools()); // r290 P5.
    tools.extend(management::tools().into_iter().filter(|t| t["name"] != "agent_archive"));
    tools.extend(archive_mcp::definitions());
    tools.push(crate::management::v2::member_settings::tool());
    tools.extend(services::tools());
    // Delegations (委托): agent_list / agent_delegate / delegation_* (asks design §6).
    tools.extend(crate::asks::tools::definitions());
    // Agent → owner messages (served on the delegation route).
    tools.push(crate::owner_notify::tool::definition());
    // 备忘: owner_pin / owner_pins (served on the delegation route).
    tools.extend(crate::owner_pins::tool::definitions());
    // Artifacts (served on the delegation route too).
    tools.extend(crate::artifacts::tools::definitions(crate::asks::tools::ToolRuntime::Codex));
    tools.extend(super::mcp_browser::definitions());
    tools.push(crate::management::v2::file_data::task_file_read_definition());
    // Workflows (served on the delegation route too).
    tools.extend(crate::workflows::tools::definitions());
    // Search-only provider request (profile `searchTool`).
    tools.push(super::web_search::definition());
    add_name_scope_fields(&mut tools);
    json!({ "tools": tools })
}

fn add_name_scope_fields(tools:&mut [Value]) {
    for tool in tools {
        if matches!(tool["name"].as_str(),Some("agent_delegate"|"agent_tell"|"agent_pause"|"agent_resume"|"quota_guard"|"alarm_set"|"agent_archive"|"agent_restore"|"member_runtime"|"member_replace")) {
            tool["inputSchema"]["properties"]["targetScope"]=crate::agent_names::scope_schema();
        }
    }
}

/// [`tools`] with the delegation tools worded for `runtime`; `wait` lists
/// `delegation_wait`.
pub fn tools_for(runtime: crate::asks::tools::ToolRuntime, wait: bool) -> Value {
    let mut list = tools();
    if let Some(tools) = list["tools"].as_array_mut() {
        tools.retain(|tool| {
            !tool["name"].as_str().is_some_and(|name| crate::asks::tools::is_tool(name) || crate::artifacts::tools::is_tool(name))
        });
        tools.extend(crate::asks::tools::definitions_for(runtime, wait));
        tools.extend(crate::artifacts::tools::definitions(runtime));
        add_name_scope_fields(tools);
    }
    list
}

/// Old tool names from before the 2026-10-07 rename
/// (docs/research/cutex-tool-naming.md, Rollout). `tools/call` still accepts
/// them for one release; `tools/list` never shows them. Renamed tools run the
/// new tool; removed tools answer `no_write` naming the replacement.
///
/// DROP this table (and [`legacy_call`]) in the first release after the
/// rename has shipped and every agent has restarted on the new names.
mod legacy {
    pub(super) enum Legacy {
        /// Same arguments, new name.
        Renamed(&'static str),
        /// `cutex_agent_management`: the tool is chosen by `operation`.
        Management,
        /// Gone; the detail names the replacement.
        Removed(&'static str),
    }

    const LIST: &str = "This tool was removed: use agent_list.";
    const TASKS: &str = "The Task Service tools were removed: use agent_delegate to hand work to another agent.";

    pub(super) const TOOLS: &[(&str, Legacy)] = &[
        ("set_alarm", Legacy::Renamed(super::ALARM_SET)),
        ("list_alarms", Legacy::Renamed(super::ALARM_LIST)),
        ("cancel_alarm", Legacy::Renamed(super::ALARM_CANCEL)),
        ("cutex_service_register", Legacy::Renamed(super::services::REGISTER)),
        ("cutex_service_update", Legacy::Renamed(super::services::UPDATE)),
        ("cutex_service_unregister", Legacy::Renamed(super::services::UNREGISTER)),
        ("cutex_service_list", Legacy::Renamed(super::services::LIST)),
        ("cutex_agent_management", Legacy::Management),
        ("send", Legacy::Removed("The send tool was removed: use agent_delegate when the other agent should act on it (notify: passive if you don't need the result), or agent_tell for a note.")),
        ("query_managed", Legacy::Removed(LIST)),
        ("cutex_agent_list", Legacy::Removed(LIST)),
        ("cutex_task_service", Legacy::Removed(TASKS)),
        ("cutex_task_service_read", Legacy::Removed(TASKS)),
        ("cutex_task_service_director", Legacy::Removed(TASKS)),
        ("cutex_task_service_terminal", Legacy::Removed(TASKS)),
        // r219: drop in r220 with the other tombstones.
        ("director_rotate", Legacy::Removed(DIRECTOR_ROTATE)),
    ];

    pub(super) const DIRECTOR_ROTATE: &str = crate::agent_management::DIRECTOR_ROTATE_REMOVED;

    pub(super) const MANAGEMENT_QUERY: &str = LIST;
    pub(super) const MANAGEMENT_OTHER: &str = "cutex_agent_management was split: use agent_create, agent_archive, member_runtime or member_replace.";
}

/// The tool a `tools/call` name runs: itself, or the new tool behind an old
/// name ([`legacy::TOOLS`]). Removed tools are refused before anything is sent.
fn legacy_call<'a>(name: &'a str, args: Value) -> Result<(&'a str, Value), ToolRefusal> {
    let Some((_, legacy)) = legacy::TOOLS.iter().find(|(old, _)| *old == name) else {
        return Ok((name, args));
    };
    let removed = |detail: &str| ToolRefusal { code: "tool_removed", detail: detail.to_string() };
    match legacy {
        legacy::Legacy::Renamed(new) => Ok((new, args)),
        legacy::Legacy::Removed(detail) => Err(removed(detail)),
        legacy::Legacy::Management => match management::legacy_call(&args) {
            Some(call) => Ok(call),
            None if args["operation"] == "query_managed" => Err(removed(legacy::MANAGEMENT_QUERY)),
            None if args["operation"] == "director_rotate" => Err(removed(legacy::DIRECTOR_ROTATE)),
            None => Err(removed(legacy::MANAGEMENT_OTHER)),
        },
    }
}

/// External clients need not implement cute-codex's per-call metadata extension.
/// A launcher may pin the protocol thread once; supplied metadata must agree.
fn caller_thread(params: &Value, bound_thread: Option<&str>) -> anyhow::Result<String> {
    let supplied = params.get("_meta").and_then(|meta| meta.get("threadId"));
    let supplied = supplied.map(|value| {
        value.as_str().context("invalid MCP threadId")
            .and_then(crate::session::identity::normalize_codex_session_id)
    }).transpose()?;
    let bound = bound_thread.map(crate::session::identity::normalize_codex_session_id).transpose()?;
    if let (Some(supplied), Some(bound)) = (&supplied, &bound) {
        anyhow::ensure!(supplied == bound, "MCP threadId differs from launcher binding");
    }
    bound.or(supplied).context("MCP threadId missing: use launcher binding or per-call metadata")
}

/// Launcher bindings are explicit. Native root discovery is fresh on every
/// request: a shared MCP process can survive a parent thread replacement.
fn current_parent_binding(bound:Option<&str>,load:impl FnOnce()->Option<String>)->Option<String> {
    bound.map(str::to_owned).or_else(load)
}

/// Caller identity comes only from launcher state/native transport metadata.
/// The child never borrows a parent management principal.
fn caller_scope(params:&Value,bound:Option<&str>,child_env:Option<&str>)->anyhow::Result<(String,Option<String>)> {
    let supplied=params.pointer("/_meta/threadId").map(|v|v.as_str().context("invalid MCP threadId")
        .and_then(crate::session::identity::normalize_codex_session_id)).transpose()?;
    let Some(root)=bound else {anyhow::ensure!(child_env.is_none(),"native child requires a verified parent binding");return Ok((caller_thread(params,None)?,None));};
    if let Some(child)=child_env {
        anyhow::ensure!(super::native_subagent::valid_child(child),"invalid native child identity");
        anyhow::ensure!(supplied.as_deref().is_none_or(|id|id==root || id==child),"MCP child metadata differs from launcher");
        return Ok((root.to_owned(),Some(child.to_owned())));
    }
    if let Some(child)=supplied.filter(|id|id!=root) {return Ok((root.to_owned(),Some(child)));}
    Ok((caller_thread(params,Some(root))?,None))
}

/// The default `action_id` of an ask tool call (asks §6.1), known before the
/// first side effect: (runtime, generation, thread, turn, tool, canonical
/// arguments). The turn comes from cute-codex's per-call metadata
/// (`x-codex-turn-metadata.turn_id`), else the call id (`callId`, Claude
/// Code's `claudecode/toolUseId`), else `call` = this one JSON-RPC call
/// (`rpc_call_key`: the outer request id within this MCP process), so
/// distinct calls without metadata never share an id while a retransmit of
/// the same request keeps it. A model-supplied `action_id` argument wins on
/// the bus side.
pub(crate) fn derive_action_id(params: &Value, call: &str, runtime: &RuntimeAgentId, generation: u64, thread: &str, tool: &str, args: &Value) -> String {
    let meta = &params["_meta"];
    fn given(value: Option<&Value>) -> Option<&str> {
        value.and_then(Value::as_str).filter(|key| !key.trim().is_empty())
    }
    let turn = given(meta.pointer("/x-codex-turn-metadata/turn_id"))
        .or_else(|| given(meta.get("callId")))
        .or_else(|| given(meta.get("claudecode/toolUseId")))
        .map(str::to_string)
        .unwrap_or_else(|| format!("rpc:{call}"));
    let digest = crate::approvals::request_digest(&json!({
        "runtime": runtime.as_str(),
        "generation": generation,
        "thread": thread,
        "turn": turn,
        "tool": tool,
        "arguments": args,
    }));
    format!("auto-{}", &digest[..32])
}

/// The per-call fallback key of `derive_action_id`: the outer JSON-RPC
/// request id, scoped to this MCP process (`process` is random per run, so
/// a client that restarts its id counter after a reconnect gets new ids).
fn rpc_call_key(process: &str, request_id: &Value) -> String {
    format!("{process}:{request_id}")
}

/// A call's identity is independent of its payload. Changed arguments on an
/// explicit replay must conflict, rather than silently create another action.
fn receipt_action_id(params: &Value, call: &str, runtime: &RuntimeAgentId,
    generation: u64, thread: &str, tool: &str) -> String {
    let meta=&params["_meta"];
    let occurrence=meta["callId"].as_str().or_else(||meta["claudecode/toolUseId"].as_str())
        .filter(|s|!s.is_empty()).unwrap_or(call);
    let digest=crate::approvals::request_digest(&json!({"runtime":runtime.as_str(),
        "generation":generation,"thread":thread,"turn":call_turn_id(params),"call":occurrence,"tool":tool}));
    format!("call-{}",&digest[..48])
}

/// The turn of a tool call from cute-codex's per-call metadata, if any.
fn call_turn_id(params: &Value) -> Option<String> {
    params["_meta"]
        .pointer("/x-codex-turn-metadata/turn_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|turn| !turn.is_empty() && turn.len() <= 200)
        .map(str::to_string)
}

/// Cutex exposes no MCP resources or prompts, so `initialize` advertises only
/// `tools`. Clients (Codex's `list_mcp_resources`) still call the listing
/// methods without checking capabilities: answer them with empty lists.
fn empty_listing(method: &str) -> Option<Value> {
    match method {
        "resources/list" => Some(json!({"resources": []})),
        "resources/templates/list" => Some(json!({"resourceTemplates": []})),
        "prompts/list" => Some(json!({"prompts": []})),
        _ => None,
    }
}

/// A request method the façade does not implement (JSON-RPC -32601).
#[derive(Debug)]
struct UnsupportedMethod;

impl std::fmt::Display for UnsupportedMethod {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("unsupported MCP method")
    }
}

impl std::error::Error for UnsupportedMethod {}

/// The JSON-RPC error for a failed request; never echoes the cause.
fn rpc_error(id: &Value, error: &anyhow::Error) -> Value {
    if error.is::<UnsupportedMethod>() {
        return json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}});
    }
    json!({"jsonrpc":"2.0","id":id,"error":{"code":-32602,"message":"Cutex rejected operation, caller metadata, or authenticated service request"}})
}

fn watch_tools(
    port: u16,
    token: std::sync::Arc<String>,
    runtime: RuntimeAgentId,
    output: std::sync::Arc<std::sync::Mutex<std::io::Stdout>>,
    listed_catalog: Value,
) -> std::sync::mpsc::Sender<()> {
    use std::io::Write;
    use std::sync::mpsc::{channel, RecvTimeoutError};
    let (stop, stopped) = channel();
    std::thread::spawn(move || {
        // Start with the response already sent to this client, so a concurrent
        // authority change between tools/list and registering the watch is seen.
        let mut catalog = listed_catalog;
        loop {
            if let Ok(revision) = crate::agent_bus::client::fetch_catalog_revision(port, &token, &runtime) {
                let current = catalog_state(&revision);
                if catalog != current {
                    let Ok(mut output) = output.lock() else { break };
                    if writeln!(output, "{{\"jsonrpc\":\"2.0\",\"method\":\"notifications/tools/list_changed\"}}")
                        .and_then(|()| output.flush()).is_err() {
                        break;
                    }
                    catalog = current;
                }
            }
            let interval = std::time::Duration::from_secs(
                if catalog["maintenanceGrantRevision"].as_u64().is_some_and(|revision| revision != 0) { 2 } else { 10 },
            );
            if stopped.recv_timeout(interval) != Err(RecvTimeoutError::Timeout) {
                break;
            }
        }
    });
    stop
}

pub fn run() -> anyhow::Result<()> {
    use std::io::{BufRead, Read, Write};
    // r290 P8/P12: each MCP process installs the live five-hour attribution reader.
    let _ = crate::profile_quota_agents::attribution::install(|profile| {
        use crate::management::v2::usage::quota_attribution::{live, Selector, WindowKind};
        live(&Selector::Profile(profile.into()), WindowKind::FiveHour).ok()
    });
    let runtime = RuntimeAgentId::new(crate::config::env::var("CUTEX_AGENT_ID")?)
        .map_err(|_| anyhow::anyhow!("invalid runtime ID"))?;
    let generation: u64 = crate::config::env::var("CUTEX_RUNTIME_GENERATION")?.parse()?;
    if generation == 0 {
        bail!("current runtime generation required");
    }
    let bound_thread = crate::config::env::var("CUTEX_MCP_THREAD_ID").ok()
        .map(|value| crate::session::identity::normalize_codex_session_id(&value))
        .transpose()?;
    let token = crate::config::env::var("CUTEX_AGENT_BUS_TOKEN")?;
    let url = url::Url::parse(&crate::config::env::var("CUTEX_AGENT_BUS_URL")?)?;
    if url.scheme() != "http"
        || url.host_str() != Some("127.0.0.1")
        || url.path() != "/"
        || url.query().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        bail!("MCP requires the configured local Cutex Bus endpoint");
    }
    let port = url.port().context("explicit local Bus port required")?;
    // Native stdio servers are shared by parent/child threads. Resolve only the
    // authenticated runtime's root; per-call child ancestry is verified later.
    let env_child=crate::config::env::var(super::native_subagent::CHILD_ENV).ok();

    // approval-wait: cutex opts this façade in (Codex launch config, Claude
    // adapters declaring features.approvalWait); then gated service and
    // agent launches hold on the Bus for the owner instead of answering
    // approval_required at once. A Claude adapter runs one façade per call
    // and names the calling turn.
    let approval_wait = crate::approvals::parse_wait_secs(
        crate::config::env::var(crate::approvals::APPROVAL_WAIT_ENV).ok().as_deref(),
    );
    let env_turn = crate::config::env::var(crate::approvals::TURN_ENV)
        .ok()
        .filter(|turn| !turn.trim().is_empty());
    let mut input = std::io::stdin().lock();
    // Calls run concurrently (asks §5.8: a long agent_wait must not block a
    // parallel agent_tell); responses are written whole under a lock.
    let output = std::sync::Arc::new(std::sync::Mutex::new(std::io::stdout()));
    let token = std::sync::Arc::new(token);
    let mut calls: Vec<std::thread::JoinHandle<()>> = Vec::new();
    let process = std::sync::Arc::new(uuid::Uuid::new_v4().simple().to_string());
    let mut tool_watch = None;
    loop {
        let mut bytes = Vec::new();
        let count = input.by_ref().take(262145).read_until(b'\n', &mut bytes)?;
        if count == 0 {
            break;
        }
        if count > 262144 || bytes.last() != Some(&b'\n') {
            bail!("MCP frame exceeds limit");
        }
        let message: Value = serde_json::from_slice(&bytes)?;
        let Some(id) = message.get("id").cloned() else {
            continue;
        };
        let concurrent = message["method"] == "tools/call";
        let start_tool_watch = matches!(message["method"].as_str(), Some("tools/list" | "cutex/catalogRevision"))
            && tool_watch.is_none() && env_child.is_none();
        let respond = {
            let (token, runtime, bound_thread, output, process, env_turn, env_child) = (token.clone(), runtime.clone(), bound_thread.clone(), output.clone(), process.clone(), env_turn.clone(),env_child.clone());
            move || -> anyhow::Result<Option<Value>> {
        let id = &id;
        let mut timing = (message["method"] == "tools/call").then(|| {
            let mut trace = crate::management::v2::control_timing::Trace::new(
                crate::management::v2::control_timing::Path::from_tool(message["params"]["name"].as_str().unwrap_or("")),
            );
            trace.stage(crate::management::v2::control_timing::Stage::Validation);
            trace
        });
        let mut resolution_notes:Vec<crate::agent_names::RenameNote>=Vec::new();
        let mut watch_seed = None;
        let result = match message["method"].as_str() {
            Some("initialize") => Ok(
                json!({"protocolVersion":"2024-11-05","capabilities":{"tools":{"listChanged":true}},"serverInfo":{"name":"cutex-outbound-prototype","version":"1"}}),
            ),
            Some("ping") => Ok(json!({})),
            Some("cutex/catalogRevision") if env_child.is_none() => {
                crate::agent_bus::client::fetch_catalog_revision(port, &token, &runtime).map(|revision| {
                    if start_tool_watch {
                        watch_seed = Some(catalog_state(&revision));
                    }
                    catalog_state(&revision)
                })
            }
            Some("tools/list") => {
                let toolset = fetch_listing(port, &token, &runtime);
                if start_tool_watch {
                    watch_seed = Some(toolset.as_ref().map_or(Value::Null, catalog_state));
                }
                let list = listed_tools(toolset.as_ref());
                let root=current_parent_binding(bound_thread.as_deref(),||toolset.as_ref().and_then(|value|
                        value["parentThreadId"].as_str().and_then(|id|crate::session::identity::normalize_codex_session_id(id).ok())));
                let child=env_child.is_some() || caller_scope(&message["params"],root.as_deref(),None).is_ok_and(|(_,child)|child.is_some());
                Ok(account::catalog(if child {super::native_subagent::filter_tools(list)} else {list}))
            },
            Some(method) if empty_listing(method).is_some() => Ok(empty_listing(method).unwrap_or_default()),
            Some("tools/call") => (|| -> anyhow::Result<Value> {
                // Read the authenticated current root for each call. Neither an early
                // missing binding nor a previous thread is retained across calls.
                let root=current_parent_binding(bound_thread.as_deref(),||
                    crate::agent_bus::client::fetch_mcp_toolset(port,&token,&runtime).ok().and_then(|value|
                        value["parentThreadId"].as_str().and_then(|id|crate::session::identity::normalize_codex_session_id(id).ok())));
                #[cfg(feature = "external-subagents")]
                if message["params"]["name"].as_str().is_some_and(|n|crate::external_subagents::tools::NAMES.contains(&n)) {
                    let body=crate::external_subagents::tools::wire(&message["params"],root.as_deref(),env_child.as_deref(),runtime.as_str(),generation)?;
                    let fence=CallerFence{thread_id:root.context("parent_required")?,generation};
                    return crate::agent_bus::client::submit_mcp_control(port,&token,&runtime,&fence,
                        crate::external_subagents::tools::PATH,&body).map(normalize_bus_rejection);
                }
                let (thread, child) = caller_scope(&message["params"], root.as_deref(),env_child.as_deref())?;
                let name = message["params"]["name"]
                    .as_str()
                    .context("tool name missing")?;
                let args = message["params"]["arguments"].clone();
                let fence = CallerFence {
                    thread_id: thread,
                    generation,
                };
                let original_name = name;
                let (name, args) = legacy_call(name, args).map_err(anyhow::Error::msg)?;
                let (name, mut args) = account::request(name, args).map_err(anyhow::Error::msg)?;
                if let Some(child)=child {
                    if !super::native_subagent::allowed(name) {return Ok(super::native_subagent::refusal());}
                    return crate::agent_bus::client::submit_native_child_read(port,&token,&runtime,&fence,&child,
                        &json!({"tool":name,"arguments":args}));
                }

                // Check the live catalog before routing a request that may have
                // been made using a historical tool reference. Providers still
                // validate the bound caller and the requested operation.
                if super::tool_policy::requires_project_role(name) {
                    let toolset = crate::agent_bus::client::fetch_mcp_toolset(port, &token, &runtime)?;
                    if !tool_is_listed(&toolset, name) {
                        return Err(anyhow::Error::msg(ToolRefusal {
                            code: "tool_unavailable",
                            detail: "This tool is unavailable under your current permissions. Refresh tools/list.".into(),
                        }));
                    }
                }

                if (matches!(name, "agent_create" | "agent_delegate" | "agent_tell" | "agent_pause" | "agent_resume" | "quota_guard")
                    || management::is_tool(name) || archive_mcp::is_tool(name)) && args.get("action_id").is_none_or(Value::is_null) {
                    let key = receipt_action_id(&message["params"], &rpc_call_key(&process, id),
                        &runtime, generation, &fence.thread_id, name);
                    // Explicit key prevents the Bus from re-keying it with Claude's
                    // current turn after a timeout or turn transition.
                    if let Some(object) = args.as_object_mut() { object.insert("action_id".into(), json!(key)); }
                }
                let wait = approval_wait.map(|secs| crate::agent_bus::client::ApprovalWaitRequest {
                    secs,
                    turn_id: call_turn_id(&message["params"]).or_else(|| env_turn.clone()),
                });
                if super::mcp_browser::is_tool(name) {
                    if let Some(trace) = timing.as_mut() { trace.stage(crate::management::v2::control_timing::Stage::Dispatch); }
                    let request = super::mcp_browser::request_id(&process, id)?;
                    return Ok(super::mcp_browser::invoke(&token, &runtime, &fence, &request, name, &args));
                }
                if (crate::asks::tools::is_tool(name) && !matches!(name, action_receipts::TOOL | crate::owner_variables::TOOL)) || management::is_tool(name) || archive_mcp::is_tool(name) || name == ALARM_SET {
                    if let Some(trace) = timing.as_mut() { trace.stage(crate::management::v2::control_timing::Stage::ContextRead); }
                    let resolved = crate::agent_bus::client::submit_mcp_control(
                        port, &token, &runtime, &fence, crate::asks::short_ids::PATH,
                        &json!({"tool":name,"arguments":args}),
                    )?;
                    if resolved["ok"] != true {
                        return Ok(preflight_rejection(resolved));
                    }
                    args = resolved["arguments"].clone();
                    if let Some(notes)=resolved.get("resolutionNotes") {
                        resolution_notes=serde_json::from_value(notes.clone()).context("invalid name-resolution notes")?;
                    }
                }
                if let Some(trace) = timing.as_mut() { trace.stage(crate::management::v2::control_timing::Stage::Dispatch); }
                let mut result = if crate::maintenance::mcp::NAMES.contains(&name) {
                    crate::agent_bus::client::submit_mcp_control(port, &token, &runtime, &fence,
                        crate::maintenance::mcp::PATH, &json!({"tool":name,"arguments":args}))?
                } else if crate::personal_assistants::tools::is_tool(name) {
                    crate::agent_bus::client::submit_mcp_control(port,&token,&runtime,&fence,crate::personal_assistants::tools::PATH,&json!({"tool":name,"arguments":args}))?
                } else if crate::asks::tools::is_tool(name) || name == crate::owner_notify::tool::OWNER_NOTIFY || crate::owner_pins::tool::is_tool(name) || crate::workflows::tools::is_tool(name) {
                    let action_id = args["action_id"].as_str().map(str::to_owned).unwrap_or_else(||
                        derive_action_id(&message["params"], &rpc_call_key(&process, id), &runtime, generation, &fence.thread_id, name, &args));
                    action_reply(&action_id, crate::agent_bus::client::submit_mcp_control(
                        port, &token, &runtime, &fence, crate::asks::tools::PATH,
                        &json!({"tool": name, "arguments": args, "action_id": action_id}),
                    ))
                } else if crate::artifacts::tools::is_tool(name) {
                    // Artifacts also carry the call's turn (provenance).
                    let action_id = derive_action_id(&message["params"], &rpc_call_key(&process, id), &runtime, generation, &fence.thread_id, name, &args);
                    let mut body = json!({"tool": name, "arguments": args, "action_id": action_id});
                    if let Some(turn) = call_turn_id(&message["params"]) {
                        body["turn_id"] = json!(turn);
                    }
                    crate::agent_bus::client::submit_mcp_control(port, &token, &runtime, &fence, crate::asks::tools::PATH, &body)?
                } else if archive_mcp::is_tool(name) {
                    if args.get("action_id").is_none_or(Value::is_null) {
                        let id = receipt_action_id(&message["params"], &rpc_call_key(&process,id), &runtime,generation,&fence.thread_id,name);
                        if let Some(object)=args.as_object_mut() { object.insert("action_id".into(),json!(id)); }
                    }
                    archive_mcp::invoke(name,args,|body| crate::agent_bus::client::submit_mcp_control(
                        port,&token,&runtime,&fence,archive_mcp::PATH,body))
                } else if name == crate::management::v2::member_settings::TOOL {
                    let action_id = args["action_id"].as_str().map(str::to_owned).unwrap_or_else(||
                        derive_action_id(&message["params"], &rpc_call_key(&process, id), &runtime, generation, &fence.thread_id, name, &args));
                    if let Some(object) = args.as_object_mut() {
                        if object.get("action_id").is_none_or(Value::is_null) {
                            object.insert("action_id".into(), json!(action_id));
                        }
                    }
                    action_reply(&action_id, crate::agent_bus::client::submit_mcp_control(
                        port, &token, &runtime, &fence,
                        crate::management::v2::member_settings::BUS_PATH, &args,
                    ))
                } else if management::is_tool(name) {
                    // action_id is optional: the same call in the same turn
                    // derives the same id (exact replay); a model-supplied one wins.
                    if let Some(object) = args.as_object_mut() {
                        if object.get("action_id").is_none_or(Value::is_null) {
                            let mut keyed = Value::Object(object.clone());
                            keyed.as_object_mut().map(|keyed| keyed.remove("action_id"));
                            let action_id = derive_action_id(&message["params"], &rpc_call_key(&process, id), &runtime, generation, &fence.thread_id, name, &keyed);
                            object.insert("action_id".into(), json!(action_id));
                        }
                    }
                    // Management results keep their own receipt shape.
                    return Ok(management::invoke(management::operation_args(name, args), |body| {
                        crate::agent_bus::client::submit_mcp_control_with_wait(
                            port,
                            &token,
                            &runtime,
                            &fence,
                            "/api/agent-management/v1/actions",
                            body,
                            wait.as_ref(),
                        )
                    }));
                } else if super::web_search::is_tool(name) {
                    let mut body = json!({"arguments": args});
                    if let Some(turn) = call_turn_id(&message["params"]) {
                        body["turn_id"] = json!(turn);
                    }
                    crate::agent_bus::client::submit_mcp_control(port, &token, &runtime, &fence, super::web_search::PATH, &body)?
                } else if name == crate::management::v2::file_data::TASK_FILE_READ_TOOL {
                    let port = super::mcp_browser::endpoint_port()?;
                    crate::agent_bus::client::read_task_file(port, &token, &runtime, &fence, &args)?
                } else if services::is_tool(name) {
                    match services::request_body(name, args) {
                        Ok(body) => crate::agent_bus::client::submit_mcp_control_with_wait(
                            port, &token, &runtime, &fence, services::PATH, &body, wait.as_ref(),
                        )?,
                        Err(error) => json!({"ok":false,"code":"invalid_arguments","detail":error.to_string()}),
                    }
                } else if name == ALARM_SET {
                    crate::agent_bus::client::submit_mcp_control(
                        port, &token, &runtime, &fence, crate::asks::tools::PATH,
                        &json!({"tool":name,"arguments":args,"action_id":"alarm_set"}),
                    )?
                } else if matches!(name, ALARM_LIST | ALARM_CANCEL | SCHEDULE_LIST | "profile_list") { // r290 P5/P12.
                    let roster = crate::agent_bus::client::submit_mcp_control(
                        port, &token, &runtime, &fence,
                        crate::agent_bus::agent_auth::MCP_AGENT_LIST_PATH, &json!({}))?;
                    let outcome = (|| -> anyhow::Result<Value> {
                        anyhow::ensure!(roster["ok"] == true && roster["scope"] == "local_group_visible", "Caller registration unavailable");
                        let owner = crate::agent_bus::alarms::caller_owner(runtime.as_str())?;
                        if name == "profile_list" {return crate::profile_quota_agents::list(&owner,&args)} // r290 P12.
                        match name {
                            ALARM_LIST => {
                                anyhow::ensure!(args.as_object().is_some_and(|a|a.is_empty()),"Expected empty arguments");
                                crate::agent_bus::alarms::list(Some(&owner))
                            }
                            SCHEDULE_LIST => crate::schedules::runtime::agent_list(&owner,&args), // r290 P5.
                            _ => {
                                anyhow::ensure!(args.as_object().is_some_and(|a|a.len()==1),"Expected alarm_id only");
                                crate::agent_bus::alarms::cancel(Some(&owner),args["alarm_id"].as_str().context("alarm_id missing")?)
                            }
                        }
                    })();
                    match outcome { Ok(value)=>json!({"ok":true,"result":value}),Err(e)=>json!({"ok":false,"code":"alarm_rejected","detail":e.to_string()}) }
                } else {
                    return Err(anyhow::Error::msg(ToolRefusal {
                        code: "tool_unavailable",
                        detail: "This tool is unavailable under your current permissions. Refresh tools/list.".into(),
                    }));
                };
                if matches!(name, ALARM_SET | ALARM_LIST | ALARM_CANCEL | SCHEDULE_LIST) {
                    if let Ok(index)=crate::short_ids::session_index() {
                        crate::short_ids::render_value(&mut result,&index,crate::short_ids::settings());
                    }
                }
                if account::bus_name(original_name) != name {
                    if let Ok(caller) = crate::agent_bus::alarms::caller_owner(runtime.as_str()) {
                        super::deprecated_tools::annotate(&mut result, &caller, original_name, name);
                    }
                }
                result_projection::slim(name, &mut result);
                Ok(normalize_bus_rejection(result))
            })()
            .or_else(|error| Ok(if message["params"]["name"].as_str().is_some_and(super::mcp_browser::is_tool) {
                super::mcp_browser::failure("permission_denied")
            } else { call_failure(&error) }))
            .map(|mut result: Value| {
                if let Some(name) = message["params"]["name"].as_str() {
                    account::reply(name, &mut result);
                }
                if message["params"]["name"].as_str().is_some_and(super::mcp_browser::is_tool) {
                    return super::mcp_browser::validate_result(result).unwrap_or_else(|_| super::mcp_browser::failure("invalid_result"));
                }
                let failed = result.get("http_status").is_some()
                    || result["outcome"]["status"] == "no_write"
                    || result["outcome"]["status"] == "owner_action_required"
                    || result["outcome"]["status"] == "response_uncertain"
                    || matches!(
                        result["status"].as_str(),
                        Some("no_write" | "conflict" | "response_uncertain" | "approval_required" | "failed" | "unknown")
                    )
                    || result["ok"] == false;
                if message["params"]["name"] == "pa_file_write_check" && !failed && result["ok"] == true {
                    result = result["result"].clone();
                }
                if matches!(message["params"]["name"].as_str(),Some("pa_communication_read"|"director_request_image_read")) && !failed {
                    let images=result.as_object_mut().and_then(|r|r.remove("paImageBlocks"));
                    let mut response=result_with_name_notes(result,false,&resolution_notes);
                    if let (Some(Value::Array(blocks)),Some(content))=(images,response["content"].as_array_mut()) {
                        content.extend(blocks);
                    }
                    return response;
                }
                result_with_name_notes(result,failed,&resolution_notes)
            }),
            _ => Err(anyhow::Error::new(UnsupportedMethod)),
        };
        let timing_status = match &result { Ok(value) if value["isError"] == true => 400, Ok(_) => 200, Err(_) => 500 };
        if let Some(trace) = timing.as_mut() {
            trace.stage(crate::management::v2::control_timing::Stage::Fanout);
            // Until the response is fully written, an output failure is an
            // adapter error rather than a successful tool response.
            trace.status(500);
        }
        // Never echo transport errors/credentials into model-visible output.
        let response = match result {
            Ok(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
            Err(error) => rpc_error(id, &error),
        };
        if let Some(trace) = timing.as_mut() { trace.stage(crate::management::v2::control_timing::Stage::LockWait); }
        let mut output = output.lock().map_err(|_| anyhow::anyhow!("MCP output lock poisoned"))?;
        if let Some(trace) = timing.as_mut() { trace.stage(crate::management::v2::control_timing::Stage::ResponseWrite); }
        if message["method"] == "tools/list" {
            serde_json::to_writer(&mut *output, &ToolCatalog(&response))?;
        } else {
            serde_json::to_writer(&mut *output, &response)?;
        }
        output.write_all(b"\n")?;
        output.flush()?;
        if let Some(trace) = timing.as_mut() { trace.status(timing_status); }
        Ok(watch_seed)
            }
        };
        if concurrent {
            calls.retain(|call| !call.is_finished());
            calls.push(std::thread::spawn(move || {
                let _ = respond();
            }));
        } else {
            if let Some(catalog) = respond()? {
                tool_watch = Some(watch_tools(port, token.clone(), runtime.clone(), output.clone(), catalog));
            }
        }
    }
    for call in calls {
        let _ = checked_operation!(ThreadWait, call.join());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unreachable_bus_fallback_lists_delegation_without_wait() {
        let runtime = RuntimeAgentId::new("unreachable-bus-fixture").unwrap();
        // Port zero is reserved and cannot address a live Agent Bus listener.
        let fallback = listed_tools(fetch_listing(0, "test-token", &runtime).as_ref());
        let tools = fallback["tools"].as_array().unwrap();
        assert!(tools.iter().any(|tool| tool["name"] == crate::asks::tools::AGENT_DELEGATE));
        assert!(tools.iter().all(|tool| {
            !tool["name"].as_str().is_some_and(|name| crate::maintenance::mcp::NAMES.contains(&name))
        }));
        assert!(!fallback.to_string().contains(crate::asks::tools::DELEGATION_WAIT));
        assert!(!tools.iter().any(|tool| tool["name"] == crate::owner_notify::tool::OWNER_NOTIFY));
        assert!(tools.iter().all(|tool| {
            !tool["name"].as_str().is_some_and(super::super::tool_policy::requires_project_role)
        }));
    }

    #[test]
    fn privileged_call_requires_current_catalog_membership() {
        let listed = json!({"ok": true, "tools": ["agent_pause"]});
        let revoked = json!({"ok": true, "tools": ["agent_list"]});
        let failed = json!({"ok": false, "tools": ["agent_pause"]});
        assert!(tool_is_listed(&listed, "agent_pause"));
        assert!(!tool_is_listed(&revoked, "agent_pause"));
        assert!(!tool_is_listed(&failed, "agent_pause"));
    }

    #[test]
    fn rename_notes_leave_strict_business_receipt_json_unchanged() {
        let receipt=serde_json::to_value(crate::agent_management::AgentManagementResponse {
            schema:crate::agent_management::AgentManagementSchema::V1,
            action_id:crate::agent_management::AgentActionId::new("test-action").unwrap(),
            outcome:crate::agent_management::AgentManagementOutcome::NoWrite {code:"busy".into(),detail:"not sent".into()},
        }).unwrap();
        let notes=[crate::agent_names::RenameNote {requested_name:"Old".into(),current_name:"New".into(),
            cutex_session_id:"cutex.target".into(),scope:crate::agent_names::NameScope::Unassigned}];
        let wrapped=result_with_name_notes(receipt.clone(),true,&notes);
        assert_eq!(wrapped["content"][0]["text"],receipt.to_string());
        assert_eq!(wrapped["content"].as_array().unwrap().len(),2);
        assert!(wrapped["content"][1]["text"].as_str().unwrap().contains("Old was renamed by the owner to New"));
        assert_eq!(wrapped["isError"],true);
        assert_eq!(serde_json::from_str::<Value>(wrapped["content"][0]["text"].as_str().unwrap()).unwrap(),receipt);
        serde_json::from_str::<crate::agent_management::AgentManagementResponse>(wrapped["content"][0]["text"].as_str().unwrap()).unwrap();
    }

    #[test]
    fn resource_and_prompt_listings_are_empty() {
        assert_eq!(empty_listing("resources/list"), Some(json!({"resources": []})));
        assert_eq!(empty_listing("resources/templates/list"), Some(json!({"resourceTemplates": []})));
        assert_eq!(empty_listing("prompts/list"), Some(json!({"prompts": []})));
        assert_eq!(empty_listing("resources/read"), None);
        assert_eq!(empty_listing("tools/list"), None);
    }

    #[test]
    fn unknown_methods_answer_method_not_found() {
        let id = json!(7);
        let unknown = rpc_error(&id, &anyhow::Error::new(UnsupportedMethod));
        assert_eq!(unknown["error"]["code"], -32601);
        assert_eq!(unknown["id"], 7);
        let rejected = rpc_error(&id, &anyhow::anyhow!("token=secret"));
        assert_eq!(rejected["error"]["code"], -32602);
        assert!(!rejected.to_string().contains("secret"));
    }

    /// Strict function-declaration enum rules (Google / Vertex via
    /// OpenAI-compatible gateways): every `enum` / `const` sits next to a
    /// single `type` and all values share that one primitive type (integers
    /// count as `number`). Returns `tool: path: problem` lines.
    fn strict_enum_violations(tool: &str, schema: &Value, path: &str, out: &mut Vec<String>) {
        fn kind(value: &Value) -> &'static str {
            match value {
                Value::String(_) => "string",
                Value::Bool(_) => "boolean",
                Value::Number(n) if n.is_i64() || n.is_u64() => "integer",
                Value::Number(_) => "number",
                Value::Null => "null",
                _ => "unsupported",
            }
        }
        let Some(map) = schema.as_object() else {
            if let Some(items) = schema.as_array() {
                for (i, item) in items.iter().enumerate() {
                    strict_enum_violations(tool, item, &format!("{path}[{i}]"), out);
                }
            }
            return;
        };
        let mut values: Vec<Value> = map.get("enum").and_then(Value::as_array).cloned().unwrap_or_default();
        if let Some(value) = map.get("const") {
            values.push(value.clone());
        }
        if map.contains_key("enum") || map.contains_key("const") {
            let mut kinds: Vec<&str> = values.iter().map(kind).collect();
            if kinds.contains(&"number") {
                kinds.iter_mut().for_each(|k| if *k == "integer" { *k = "number" });
            }
            kinds.sort();
            kinds.dedup();
            let declared = map.get("type");
            let problem = if kinds.iter().any(|k| matches!(*k, "null" | "unsupported")) {
                Some("null or non-primitive value")
            } else if kinds.len() > 1 {
                Some("mixed value types")
            } else if declared.is_none() {
                Some("no type")
            } else if !declared.is_some_and(Value::is_string) {
                Some("type is not a single string")
            } else {
                let declared = declared.and_then(Value::as_str).unwrap_or_default();
                kinds.first().filter(|k| !(**k == declared || (declared == "number" && **k == "integer"))).map(|_| "type mismatch")
            };
            if let Some(problem) = problem {
                out.push(format!("{tool}: {path}: {problem}: {}", Value::Object(map.clone())));
            }
        }
        for key in ["properties", "$defs", "definitions", "patternProperties"] {
            if let Some(children) = map.get(key).and_then(Value::as_object) {
                for (name, child) in children {
                    strict_enum_violations(tool, child, &format!("{path}/{key}/{name}"), out);
                }
            }
        }
        for key in ["items", "additionalProperties", "anyOf", "oneOf", "allOf", "prefixItems", "not"] {
            if let Some(child) = map.get(key) {
                strict_enum_violations(tool, child, &format!("{path}/{key}"), out);
            }
        }
    }

    /// Every facade tool schema must pass the strict enum rules, for both
    /// runtimes' wordings.
    #[test]
    fn facade_tool_schemas_use_single_typed_enums() {
        use crate::asks::tools::ToolRuntime;
        let mut out = Vec::new();
        let mut listed = 0;
        for list in [tools(), tools_for(ToolRuntime::Codex, true), tools_for(ToolRuntime::Codex, false),
                     tools_for(ToolRuntime::Claude, true), tools_for(ToolRuntime::Claude, false)] {
            for tool in list["tools"].as_array().expect("tools") {
                listed += 1;
                let name = tool["name"].as_str().unwrap_or("?");
                strict_enum_violations(name, &tool["inputSchema"], "", &mut out);
            }
        }
        assert!(listed > 20, "{listed}");
        out.sort();
        out.dedup();
        assert!(out.is_empty(), "{} strict enum violations:\n{}", out.len(), out.join("\n"));
    }

    #[test]
    fn external_mcp_thread_binding_is_optional_but_cannot_be_overridden() {
        let thread = "018e0000-0000-7000-8000-0000a000037e";
        let other = "018e0000-0000-7000-8000-0000a000037f";
        assert_eq!(super::caller_thread(&serde_json::json!({}), Some(thread)).unwrap(), thread);
        let params = serde_json::json!({"_meta":{"threadId":thread}});
        assert_eq!(super::caller_thread(&params, None).unwrap(), thread);
        assert_eq!(super::caller_thread(&params, Some(thread)).unwrap(), thread);
        assert!(super::caller_thread(&params, Some(other)).is_err());
        assert!(super::caller_thread(&serde_json::json!({}), None).is_err());
        assert!(super::caller_thread(&serde_json::json!({"_meta":{"threadId":3}}), Some(thread)).is_err());
        assert!(super::caller_thread(&serde_json::json!({}), Some("../bad-thread")).is_err());
    }

    /// R3 (review 2026-10-11): without turn / call metadata (a launcher-bound
    /// external client, Claude Code without a tool-use id) the derived
    /// action_id comes from the outer JSON-RPC call, so an online, offline,
    /// online round trip with the same arguments gets three ids, while a
    /// retransmit of one request keeps its id. Metadata, when present, wins.
    #[test]
    fn receipt_identity_binds_occurrence_not_changed_arguments() {
        let runtime=RuntimeAgentId::new("receipt-runtime").unwrap();
        let mut params=json!({"_meta":{"callId":"c","x-codex-turn-metadata":{"turn_id":"t"}},"arguments":{"name":"one"}});
        let id=|p:&Value,call:&str| receipt_action_id(p,call,&runtime,1,"thread","agent_create");
        let first=id(&params,"process:1");
        params["arguments"]["name"]=json!("two");
        assert_eq!(first,id(&params,"process:2"));
        params["_meta"]["callId"]=json!("next");
        assert_ne!(first,id(&params,"process:2"));
        assert_ne!(id(&json!({}),"process:1"),id(&json!({}),"process:2"));
    }

    #[test]
    fn derived_action_ids_fall_back_to_the_json_rpc_call() {
        let runtime = RuntimeAgentId::new("r3-fixture").unwrap();
        let online = serde_json::json!({"change":"online","target":"x"});
        let offline = serde_json::json!({"change":"offline","target":"x"});
        let id = |params: &Value, request: Value, args: &Value| {
            derive_action_id(params, &rpc_call_key("proc-a", &request), &runtime, 1, "thread", "member_runtime", args)
        };
        let bare = serde_json::json!({"name":"member_runtime"});
        let first = id(&bare, serde_json::json!(1), &online);
        let _ = id(&bare, serde_json::json!(2), &offline);
        let third = id(&bare, serde_json::json!(3), &online);
        assert_ne!(first, third, "distinct calls must not share an action id");
        assert_eq!(first, id(&bare, serde_json::json!(1), &online), "retransmit stays stable");
        assert_ne!(id(&bare, serde_json::json!(1), &online), id(&bare, serde_json::json!("1"), &online));
        // Another MCP process (client reconnect restarting its counter).
        assert_ne!(
            first,
            derive_action_id(&bare, &rpc_call_key("proc-b", &serde_json::json!(1)), &runtime, 1, "thread", "member_runtime", &online)
        );
        // Turn metadata / call ids keep the per-turn identity across requests.
        for meta in [
            serde_json::json!({"_meta":{"x-codex-turn-metadata":{"turn_id":"t-1"}}}),
            serde_json::json!({"_meta":{"callId":"call-1"}}),
            serde_json::json!({"_meta":{"claudecode/toolUseId":"toolu_1"}}),
        ] {
            assert_eq!(id(&meta, serde_json::json!(1), &online), id(&meta, serde_json::json!(9), &online));
            assert_ne!(id(&meta, serde_json::json!(1), &online), first);
        }
        // An empty turn id is no metadata.
        let empty = serde_json::json!({"_meta":{"x-codex-turn-metadata":{"turn_id":""}}});
        assert_ne!(id(&empty, serde_json::json!(1), &online), id(&empty, serde_json::json!(3), &online));
    }

    #[test]
    fn nonbrowser_claude_envelope_keeps_launcher_thread_and_rpc_action_identity() {
        let thread = "018e0000-0000-7000-8000-0000a000037e";
        let runtime = RuntimeAgentId::new("claude-envelope-fixture").unwrap();
        let params = json!({"name":"member_runtime","arguments":{"change":"online","target":"x"}});
        assert_eq!(caller_thread(&params, Some(thread)).unwrap(), thread);
        assert!(caller_thread(&params, None).is_err(), "non-browser adapter uses launcher binding");
        let id = |params: &Value, process: &str| derive_action_id(params, &rpc_call_key(process, &json!(1)),
            &runtime, 1, thread, "member_runtime", &params["arguments"]);
        assert_eq!(id(&params, "one"), id(&params, "one"));
        assert_ne!(id(&params, "one"), id(&params, "two"), "one-shot facade processes keep separate calls");
        let mut thread_only = params.clone();
        thread_only["_meta"] = json!({"threadId":thread});
        assert_eq!(id(&params, "one"), id(&thread_only, "one"), "thread metadata is not action-id input");
        // This is precisely why the adapter must NOT inject browser callId into
        // existing non-browser tools: the established metadata precedence differs.
        thread_only["_meta"]["callId"] = json!("native-call");
        assert_ne!(id(&params, "one"), id(&thread_only, "one"));
        assert_eq!(id(&thread_only, "one"), id(&thread_only, "two"));
    }

    const AUTHORITY_KEYS: [&str; 6] = [
        "caller",
        "caller_cutex_session_id",
        "role",
        "runtime_generation",
        "token",
        "threadId",
    ];

    #[test]
    fn mcp_schema_and_parser_do_not_accept_caller_authority() {
        for tool in tools()["tools"].as_array().unwrap() {
            assert_eq!(tool["inputSchema"]["additionalProperties"], false, "{}", tool["name"]);
            for key in AUTHORITY_KEYS {
                assert!(tool["inputSchema"]["properties"].get(key).is_none(), "{} {key}", tool["name"]);
            }
        }
        // Management tools refuse such fields before anything is sent.
        for tool in management::tools() {
            let name = tool["name"].as_str().unwrap();
            for key in AUTHORITY_KEYS {
                let args = json!({"action_id":"a","cutex_session_id":"cutex.target","change":"online",key:"spoof"});
                let result = management::invoke(management::operation_args(name, args), |_| {
                    panic!("{name}: spoofed {key} transported")
                });
                assert_eq!(result["outcome"]["status"], "no_write", "{name} {key}");
            }
        }
        // So do the services tools.
        for tool in services::tools() {
            let name = tool["name"].as_str().unwrap();
            for key in AUTHORITY_KEYS {
                assert!(services::request_body(name, json!({"slug":"web",key:"spoof"})).is_err());
            }
        }
    }

    #[test]
    fn old_names_are_never_listed_and_renamed_ones_run_the_new_tool() {
        let listed: Vec<String> = tools()["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_string())
            .collect();
        for (old, legacy) in legacy::TOOLS {
            assert!(!listed.iter().any(|name| name == old), "{old} is listed");
            if let legacy::Legacy::Renamed(new) = legacy {
                assert!(listed.iter().any(|name| name == new), "{old} -> unlisted {new}");
            }
        }
        for (old, new) in [
            ("set_alarm", "alarm_set"),
            ("list_alarms", "alarm_list"),
            ("cancel_alarm", "alarm_cancel"),
            ("cutex_service_register", "service_register"),
            ("cutex_service_update", "service_update"),
            ("cutex_service_unregister", "service_unregister"),
            ("cutex_service_list", "service_list"),
        ] {
            let args = json!({"alarm_id":"x"});
            let (name, mapped) = legacy_call(old, args.clone()).unwrap();
            assert_eq!((name, mapped), (new, args));
        }
        // New and unknown names pass through unchanged.
        for name in ["alarm_set", "agent_create", "agent_tell", "no_such_tool"] {
            assert_eq!(legacy_call(name, json!({})).unwrap().0, name);
        }
    }

    #[test]
    fn old_management_operations_map_to_the_split_tools() {
        let spec = json!({"name":"A","cwd":"/w","profile":"p","runtime_backend":"host","model":"m",
            "reasoning":"low","permissions":"read-only","approval_policy":"on-request",
            "sandbox_mode":"read-only","groups":[]});
        for (old, tool, operation) in [
            (json!({"operation":"create","action_id":"a","spec":spec,"start_mode":"bootstrap_only"}), "agent_create", "create"),
            (json!({"operation":"close","action_id":"a","cutex_session_id":"cutex.t"}), "agent_archive", "close"),
            (json!({"operation":"restart","action_id":"a","cutex_session_id":"cutex.t"}), "member_runtime", "restart"),
            (json!({"operation":"replace","action_id":"a","predecessor_cutex_session_id":"cutex.t","policy":"keep_old","successor":spec,"start_mode":"bootstrap_only"}), "member_replace", "replace"),
        ] {
            let (name, args) = legacy_call("cutex_agent_management", old.clone()).unwrap();
            assert_eq!(name, tool);
            // The new tool sends the same provider request the old one did.
            let mut sent = Value::Null;
            management::invoke(management::operation_args(name, args), |body| {
                sent = body.clone();
                anyhow::bail!("stop")
            });
            assert_eq!(sent["operation"], operation);
            let mut expected = old;
            expected["schema"] = json!("cutex/agent-management/v1");
            let expected: crate::agent_management::AgentManagementRequest = serde_json::from_value(expected).unwrap();
            assert_eq!(sent, json!(expected));
        }
        let query = legacy_call("cutex_agent_management", json!({"operation":"query_managed","action_id":"q"})).unwrap_err();
        assert_eq!(query.code, "tool_removed");
        assert!(query.detail.contains("agent_list"));
        let other = legacy_call("cutex_agent_management", json!({"operation":"grant_operator"})).unwrap_err();
        assert!(other.detail.contains("agent_create") && other.detail.contains("member_runtime"));
        assert!(!other.detail.contains("director_rotate"));
        // r219: the old director_rotate operation is refused before anything is
        // sent; its recorded request shape still decodes (history), but a new
        // request is refused with tool_removed.
        let old = json!({"operation":"director_rotate","action_id":"a","expected_predecessor_cutex_session":"cutex.d",
            "expected_authority_epoch":1,"mode":"retain_predecessor_bootstrap_only","successor":spec});
        let rotate = legacy_call("cutex_agent_management", old.clone()).unwrap_err();
        assert_eq!(rotate.code, "tool_removed");
        assert!(rotate.detail.contains("owner assigns"), "{}", rotate.detail);
        let mut recorded = old;
        recorded["schema"] = json!("cutex/agent-management/v1");
        let recorded: crate::agent_management::AgentManagementRequest = serde_json::from_value(recorded).unwrap();
        assert_eq!(recorded.validate().unwrap_err().code(), "tool_removed");
    }

    #[test]
    fn removed_tools_answer_no_write_naming_the_replacement() {
        for (old, replacement) in [
            ("send", "agent_delegate"),
            ("send", "agent_tell"),
            ("query_managed", "agent_list"),
            ("cutex_agent_list", "agent_list"),
            ("cutex_task_service", "agent_delegate"),
            ("cutex_task_service_read", "agent_delegate"),
            ("cutex_task_service_director", "agent_delegate"),
            ("cutex_task_service_terminal", "agent_delegate"),
            ("director_rotate", "owner assigns the project Director"),
        ] {
            let refusal = legacy_call(old, json!({})).unwrap_err();
            let result = call_failure(&anyhow::Error::msg(refusal));
            assert_eq!(result["status"], "no_write", "{old}");
            assert_eq!(result["code"], "tool_removed", "{old}");
            assert!(result["detail"].as_str().unwrap().contains(replacement), "{old}: {result}");
        }
    }

    #[test]
    fn failures_distinguish_not_sent_from_outcome_unknown() {
        use crate::agent_bus::client::{BusUnreachable, ResponseUncertain};
        let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
        let unreachable = anyhow::Error::new(refused).context(BusUnreachable("connect".into()));
        assert_eq!(call_failure(&unreachable)["status"], "no_write");
        assert_eq!(call_failure(&unreachable)["code"], "bus_unavailable");
        let reply = action_reply("call-stable", Err(anyhow::anyhow!("secret").context(ResponseUncertain)));
        assert_eq!(reply["action_id"], "call-stable");
        assert_eq!(reply["outcomeUnknown"], true);
        assert!(!reply.to_string().contains("secret"));
        let reply = action_reply("call-stable", Ok(json!({"http_status":503})));
        assert_eq!(reply["action_id"], "call-stable");
        assert_eq!(reply["outcomeUnknown"], true);
        let lost = anyhow::anyhow!("read timed out with token-ish detail").context(ResponseUncertain);
        let lost = call_failure(&lost);
        assert_eq!(lost["status"], "response_uncertain");
        assert!(!lost.to_string().contains("token-ish"));
        for stale in ["cutex_agent_list", "query_managed", "cutex_service_list", "external_message_id"] {
            assert!(!lost["detail"].as_str().unwrap().contains(stale), "{stale}");
        }
        let Err(invalid) = serde_json::from_value::<crate::agent_bus::alarms::SetArgs>(json!({"to":"x"})) else {
            panic!("alarm arguments without alarm_id parsed");
        };
        let invalid = call_failure(&anyhow::Error::new(invalid));
        assert_eq!(invalid["code"], "invalid_arguments");
        assert_eq!(invalid["status"], "no_write");

        let rejected = normalize_bus_rejection(json!({"http_status":403,"error":{"ok":false,"code":"recipient_outside_boundary","message":"outside"}}));
        assert_eq!(rejected["status"], "no_write");
        assert_eq!(rejected["code"], "recipient_outside_boundary");
        let capacity = crate::personal_assistants::error_message("open_request_limit");
        let clarification = normalize_bus_rejection(json!({"http_status":409,"error":{"error":{
            "code":"open_request_limit","message":capacity
        }}}));
        assert_eq!(clarification["code"], "open_request_limit");
        assert_eq!(clarification["status"], "no_write");
        assert!(clarification["detail"].as_str().unwrap().contains(capacity));
        let odd = normalize_bus_rejection(json!({"http_status":400,"error":{"code":"has space"}}));
        assert_eq!(odd["code"], "rejected");
        let server = normalize_bus_rejection(json!({"http_status":502,"error":{"message":"internal path C:/x"}}));
        assert_eq!(server["status"], "response_uncertain");
        assert!(!server.to_string().contains("C:/x"));
        let fine = json!({"ok":true});
        assert_eq!(normalize_bus_rejection(fine.clone()), fine);
    }

    #[test]
    fn mcp_preserves_only_numeric_current_revision_for_revision_conflicts() {
        let result = |status, code, revision| normalize_bus_rejection(json!({
            "http_status":status,
            "error":{"error":{"code":code,"message":"Reload first",
                "details":{"currentRevision":revision,"unrelated":"internal data"}}}
        }));
        for code in ["pin_revision_conflict", "revision_conflict"] {
            let conflict = result(409, code, json!(7));
            assert_eq!(conflict["code"], code);
            assert_eq!(conflict["currentRevision"], 7);
            assert!(conflict.get("details").is_none());
            let response = result_with_name_notes(conflict, true, &[]);
            let payload: Value = serde_json::from_str(response["content"][0]["text"].as_str().unwrap()).unwrap();
            assert_eq!(response["isError"], true);
            assert_eq!(payload["currentRevision"], 7);
            for invalid in [json!("7"), json!(-1), json!(1.5), json!(crate::role_revision::MAX_JSON_SAFE_INTEGER + 1)] {
                assert!(result(409, code, invalid).get("currentRevision").is_none());
            }
        }
        assert!(result(409, "other_conflict", json!(7)).get("currentRevision").is_none());
        assert!(result(400, "pin_revision_conflict", json!(7)).get("currentRevision").is_none());
    }

    #[test]
    fn short_id_preflight_rejections_are_never_uncertain() {
        let old_bus = preflight_rejection(json!({"http_status":404,"error":{"error":"not_found"}}));
        assert_eq!((old_bus["status"].clone(), old_bus["code"].clone()), (json!("no_write"), json!("not_found")));
        let down = preflight_rejection(json!({"http_status":503,"error":{"message":"internal path C:/x"}}));
        assert_eq!((down["status"].clone(), down["code"].clone()), (json!("no_write"), json!("id_resolution_unavailable")));
        assert!(!down.to_string().contains("C:/x"));
        let resolver = json!({"ok":false,"code":"id_ambiguous","candidates":[]});
        assert_eq!(preflight_rejection(resolver.clone()), resolver);
    }
}

#[cfg(test)]
mod native_child_scope_tests {
    use super::*;
    const ROOT:&str="018e0000-0000-7000-8000-0000a0000001";
    const CHILD:&str="018e0000-0000-7000-8000-0000a0000002";
    #[test] fn native_parent_binding_refreshes_after_missing_root_and_thread_replacement() {
        assert_eq!(current_parent_binding(None,||None),None);
        let first=current_parent_binding(None,||Some(ROOT.into()));
        assert_eq!(first.as_deref(),Some(ROOT));
        let replaced=current_parent_binding(None,||Some(CHILD.into()));
        assert_eq!(replaced.as_deref(),Some(CHILD));
        // A surviving facade recognizes the replacement parent as the parent,
        // rather than using the old positive binding to classify it as a child.
        assert_eq!(caller_scope(&json!({"_meta":{"threadId":CHILD}}),replaced.as_deref(),None).unwrap(),(CHILD.into(),None));
        assert_eq!(current_parent_binding(None,||None),None,"old roots must not survive missing runtime state");
        assert_eq!(current_parent_binding(Some(ROOT),||panic!("explicit launcher binding")),Some(ROOT.into()));
    }
    #[test] fn native_and_claude_children_do_not_replace_parent_fence() {
        assert_eq!(caller_scope(&json!({"_meta":{"threadId":CHILD}}),Some(ROOT),None).unwrap(),(ROOT.into(),Some(CHILD.into())));
        assert_eq!(caller_scope(&json!({"_meta":{"threadId":ROOT}}),Some(ROOT),Some("a3f74c9")).unwrap(),(ROOT.into(),Some("a3f74c9".into())));
        assert_eq!(caller_scope(&json!({"_meta":{"threadId":ROOT}}),Some(ROOT),None).unwrap(),(ROOT.into(),None));
        assert!(caller_scope(&json!({"_meta":{"threadId":CHILD}}),Some(ROOT),Some("different")).is_err());
        assert_eq!(caller_scope(&json!({"arguments":{"childId":CHILD}}),Some(ROOT),None).unwrap(),(ROOT.into(),None));
        assert!(caller_scope(&json!({"_meta":{"threadId":ROOT}}),None,Some("child")).is_err());
    }
}

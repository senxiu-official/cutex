//! Resolve agent-tool arguments before any action digest or side effect.
use super::{
    store::{AskError, AskState},
    tools::ToolContext,
};
use crate::short_ids::{Entry, Index, Kind};
use crate::personal_assistants::project_rules::MemberEvidence;
use serde_json::{json, Value};

pub const PATH: &str = "/api/asks/v1/resolve-ids";
// Absorb ordinary writer contention without asking agents to retry business
// calls. Persistent contention still refuses before receipt/business admission.
const PREFLIGHT_LOOKUP_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);
#[cfg(test)]
thread_local! { static LOCAL_PIN_ACCESSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
fn note_local_pin_access() {
    #[cfg(test)]
    LOCAL_PIN_ACCESSES.with(|count|count.set(count.get()+1));
}
fn failure(e: anyhow::Error) -> AskError {
    AskError::new(
        "persistence_unavailable",
        format!("identifier lookup: {e:#}"),
    )
}
fn participant(state: &AskState, ask: &str, caller: &str) -> bool {
    state.asks.get(ask).is_some_and(|ask| {
        ask.readable_by(caller) || (ask.remote.is_none() && ask.target_cutex_session_id == caller)
    })
}
pub fn universe(ctx: &ToolContext<'_>) -> Result<Index, AskError> {
    let ids = ctx.store.overview_ids().map_err(failure)?;
    let dir = ctx.world.directory()?;
    let mut entries: Vec<_> = dir
        .agents
        .values()
        .map(|a| Entry {
            id: a.cutex_session_id.clone(),
            name: a.name.clone(),
        })
        .chain(
            ids.into_iter().map(Entry::id),
        )
        .collect();
    entries.extend(ctx.store.archived_identities().map_err(failure)?.into_iter().map(|(_,id)|Entry::id(id)));
    if let Some(store) = ctx.world.document_store() {
        entries.extend(store.all_ids().map_err(failure)?.into_iter().map(Entry::id));
    }
    Ok(Index::new(entries))
}
fn resolve(
    ctx: &ToolContext<'_>,
    state: &AskState,
    input: &str,
    kinds: &[Kind],
    on_ask: Option<&str>,
) -> Result<String, AskError> {
    resolve_with_supervision(ctx, state, input, kinds, on_ask, &Default::default())
}

fn resolve_with_supervision(
    ctx: &ToolContext<'_>,
    state: &AskState,
    input: &str,
    kinds: &[Kind],
    on_ask: Option<&str>,
    supervised: &std::collections::BTreeSet<&str>,
) -> Result<String, AskError> {
    let mut visible = Vec::new();
    if kinds.contains(&Kind::Ask) {
        visible.extend(
            state
                .asks
                .range(String::new()..)
                .filter(|(id, ask)| {
                    ask.readable_by(ctx.caller)
                        || (ask.remote.is_none() && ask.target_cutex_session_id == ctx.caller)
                        || supervised.contains(id.as_str())
                })
                .map(|(id, _)| Entry::id(id.clone())),
        );
    }
    if kinds.contains(&Kind::Question) {
        visible.extend(
            state
                .questions
                .range(String::new()..)
                .filter(|(_, q)| participant(state, &q.ask_id, ctx.caller)
                    || state.asks.get(&q.ask_id).is_some_and(|ask|super::questions::may_answer(ask,ctx.caller).unwrap_or(false)))
                .map(|(id, _)| Entry::id(id.clone())),
        );
    }
    if kinds.contains(&Kind::Artifact) {
        visible.extend(
            state
                .artifacts
                .range(String::new()..)
                .filter(|(id, art)| {
                    if let Some(ask_id) = on_ask {
                        state.asks.get(ask_id).is_some_and(|ask| {
                            ask.body.attachments.contains(id)
                                || ask.body.text_artifact.as_ref() == Some(id)
                                || art.asks.iter().any(|a| a == ask_id)
                                || state.answers.values().any(|a| {
                                    a.ask_id == ask_id && a.artifact_id.as_ref() == Some(id)
                                })
                        })
                    } else {
                        art.readers.iter().any(|r| r == ctx.caller)
                            || art.asks.iter().any(|a| participant(state, a, ctx.caller))
                    }
                })
                .map(|(id, _)| Entry::id(id.clone())),
        );
    }
    if kinds.contains(&Kind::Document) {
        if let Some(store) = ctx.world.document_store() {
            visible.extend(
                store
                    .id_candidates(input, Some(ctx.caller))
                    .map_err(failure)?
                    .into_iter()
                    .map(Entry::id),
            );
        }
    }
    let mut all: Vec<_> = state
        .asks
        .keys()
        .chain(state.questions.keys())
        .chain(state.artifacts.keys())
        .map(|id| Entry::id(id.clone()))
        .collect();
    all.extend(visible.iter().cloned());
    if let Some(store) = ctx.world.document_store() {
        all.extend(store.all_ids().map_err(failure)?.into_iter().map(Entry::id));
    }
    Index::new(visible).resolve(
        input,
        &Index::new(all),
        crate::short_ids::settings().minimum(),
    )
}

pub fn normalize(ctx: &ToolContext<'_>, tool: &str, args: Value) -> Result<Value, AskError> {
    normalize_with_notes(ctx,tool,args,None).map(|(arguments,_)|arguments)
}

pub fn normalize_with_notes(ctx: &ToolContext<'_>, tool: &str, args: Value, action: Option<&str>)
    -> Result<(Value,Vec<crate::agent_names::RenameNote>),AskError> {
    let mut notes=Vec::new();
    let arguments=normalize_inner(ctx,tool,args,false,action,&mut notes)?;
    Ok((arguments,notes))
}

fn assistant_evidence(caller: &str, tool: &str) -> Result<Option<MemberEvidence>, AskError> {
    if !matches!(tool, "agent_tell" | "agent_delegate") { return Ok(None); }
    MemberEvidence::prepare(caller).map_err(super::directory::Directory::assistant_scope_error)
}

fn selected_local_name(
    ctx: &ToolContext<'_>,
    tool: &str,
    input: &str,
    scope: Option<&crate::agent_names::NameScope>,
    evidence: Option<&MemberEvidence>,
) -> Result<crate::agent_names::NameResolution, AskError> {
    if matches!(
        tool,
        "agent_archive" | "agent_restore" | "member_runtime" | "member_replace"
    ) && is_complete_session_id(input)
    {
        return Ok(crate::agent_names::NameResolution {
            cutex_session_id: input.trim().into(),
            current_name: input.trim().into(),
            scope: scope
                .cloned()
                .unwrap_or(crate::agent_names::NameScope::Unassigned),
            index_revision: 0,
            rename_notes: Vec::new(),
        });
    }
    let mut directory = ctx.world.directory()?;
    if let Some(evidence) = evidence {
        directory.include_assistant_projects(ctx.caller, evidence)?;
    }
    let contact = match tool {
        "agent_tell" => Some(crate::mention_grants::Contact::Message),
        "agent_delegate" => Some(crate::mention_grants::Contact::Delegate),
        _ => None,
    };
    if let Some(right) = contact {
        if let Some(agent) = directory.grant_contact(ctx.caller, input, right) {
            let target_scope = crate::agent_names::NameScope::for_project(agent.project.as_deref());
            if scope.is_none_or(|s| s == &target_scope) {
                return Ok(crate::agent_names::NameResolution {
                    cutex_session_id: agent.cutex_session_id.clone(),
                    current_name: agent.label(),
                    scope: target_scope,
                    index_revision: 0,
                    rename_notes: Vec::new(),
                });
            }
        }
    }
    let ordinary = if matches!(tool, "agent_tell" | "alarm_set") {
        directory.resolve_tell_scoped(ctx.caller, input, scope)
    } else {
        directory.resolve_scoped(Some(ctx.caller), input, scope)
    };
    if tool == "agent_tell" && scope.is_none()
        && ordinary.as_ref().is_err_and(|error| may_resolve_pa(tool, error))
    {
        if evidence.is_none() && is_complete_session_id(input)
            && directory.assistant_reply(ctx.caller, input.trim())?.is_some()
        {
            return Ok(crate::agent_names::NameResolution {
                cutex_session_id: input.trim().into(),
                current_name: input.trim().into(),
                scope: crate::agent_names::NameScope::Unassigned,
                index_revision: 0,
                rename_notes: Vec::new(),
            });
        }
        if let Some((id, name)) = crate::personal_assistants::communications::resolve_local_tell(ctx.caller, input.trim())? {
            let target_scope = crate::agent_names::NameScope::for_project(directory.get(&id).and_then(|agent| agent.project.as_deref()));
            return Ok(crate::agent_names::NameResolution {
                cutex_session_id: id,
                current_name: name,
                scope: target_scope,
                index_revision: 0,
                rename_notes: Vec::new(),
            });
        }
    }
    ordinary.map(|(_, resolution)| resolution)
}

fn may_resolve_pa(tool: &str, error: &AskError) -> bool {
    matches!(tool, "agent_tell" | "agent_delegate")
        && matches!(error.code, "id_not_found" | "recipient_outside_boundary")
}

fn pa_name(
    tool: &str,
    row: crate::personal_assistants::project_contacts::Contact,
) -> Result<crate::agent_names::NameResolution, AskError> {
    if tool == "agent_delegate" {
        return Err(AskError::new(
            crate::personal_assistants::boundaries::REQUEST_REQUIRED,
            "Use director_contact_assistant to send an asynchronous request.",
        ));
    }
    Ok(crate::agent_names::NameResolution {
        cutex_session_id: row.session_id,
        current_name: row.display_name,
        scope: crate::agent_names::NameScope::for_project(Some(&row.project_id)),
        index_revision: 0,
        rename_notes: Vec::new(),
    })
}

fn selected_name(
    ctx: &ToolContext<'_>,
    tool: &str,
    input: &str,
    scope: Option<&crate::agent_names::NameScope>,
) -> Result<crate::agent_names::NameResolution, AskError> {
    let evidence = assistant_evidence(ctx.caller, tool)?;
    let ordinary = selected_local_name(ctx, tool, input, scope, evidence.as_ref());
    match ordinary {
        Err(e) if may_resolve_pa(tool, &e) => {
            let row =
                crate::personal_assistants::project_contacts::lookup(ctx.caller, input, scope)
                    .map_err(failure)?
                    .ok_or(e)?;
            pa_name(tool, row)
        }
        other => other,
    }
}

fn changed_name() -> AskError {
    AskError::new(
        "name_index_changed",
        "the target directory changed during preflight; retry the same action_id",
    )
    .with(json!({"retryable": true}))
}

fn evidence_error(error: anyhow::Error) -> AskError {
    if error
        .downcast_ref::<crate::personal_assistants::Fault>()
        .is_some_and(|fault| matches!(fault.0, "scope_changed" | "catalog_changed"))
        || error
            .downcast_ref::<crate::peers::Error>()
            .is_some_and(|error| error.code == "catalog_changed")
    {
        changed_name()
    } else {
        failure(error)
    }
}

fn verify_complete_target(
    input: &str,
    resolution: crate::agent_names::NameResolution,
) -> Result<crate::agent_names::NameResolution, AskError> {
    if !is_complete_session_id(&resolution.cutex_session_id)
        || crate::short_ids::query(input).hex
            != crate::short_ids::query(&resolution.cutex_session_id).hex
    {
        return Err(AskError::new(
            "id_not_found",
            "no accessible agent matches this complete session ID",
        ));
    }
    Ok(resolution)
}

fn local_pin_resolution(binding:crate::name_target_pins::Binding)->Result<crate::agent_names::NameResolution,AskError> {
    if binding.peer_id.is_some() {return Err(AskError::new("idempotency_conflict","this action is bound to a remote target"))}
    let resolution:crate::agent_names::NameResolution=serde_json::from_value(binding.detail)
        .map_err(|_|AskError::new("name_target_pins_corrupt","invalid stored name-resolution metadata"))?;
    if resolution.cutex_session_id!=binding.cutex_session_id
        ||resolution.rename_notes.iter().any(|note|note.cutex_session_id!=binding.cutex_session_id) {
        return Err(AskError::new("name_target_pins_corrupt","resolution metadata does not match the pinned identity"));
    }
    Ok(resolution)
}

// Called by the synchronous control worker before business admission. Never
// retry a business operation while waiting for the authority fence.
fn name_pin_fence(authority:&crate::agent_management::AgentManagementStore)
    -> Result<crate::platform::lock_accounting::FileGuard,AskError> {
    let deadline=std::time::Instant::now()+PREFLIGHT_LOOKUP_LOCK_TIMEOUT;
    loop {
        if let Some(fence)=authority.try_lock_delivery_mutations()
            .map_err(|error|AskError::new("persistence_unavailable",error.to_string()))? {
            return Ok(fence);
        }
        let remaining=deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return Err(AskError::new("admission_busy","the name authority is busy; retry the same action_id"));
        }
        crate::platform::lock_accounting::checked_operation!(
            RetrySleep, std::thread::sleep(remaining.min(std::time::Duration::from_millis(20)))
        );
    }
}

fn pinned_name(
    ctx: &ToolContext<'_>,
    tool: &str,
    input: &str,
    scope: Option<&crate::agent_names::NameScope>,
    action: Option<&str>,
    digest: &str,
    preflight: bool,
) -> Result<crate::agent_names::NameResolution, AskError> {
    use crate::name_target_pins::{self as pins, Binding, Key};
    // Full IDs arriving at the business handler are the canonical projection
    // of preflight's already-pinned request. They must not hash as a new raw
    // named request. Preflight pins both names and explicit IDs.
    let canonical = !preflight && ctx.world.directory()?.agents.contains_key(input.trim());
    let Some(action) =
        action.filter(|_| ctx.facade >= super::tools::FACADE_AGENT_NAMES && !canonical)
    else {
        return selected_name(ctx, tool, input, scope);
    };
    let key = Key {
        caller: ctx.caller,
        tool,
        action,
        digest,
    };
    let pin_error = |error: pins::PinError| {
        AskError::new(error.code(), format!("durable target binding: {error}"))
    };
    note_local_pin_access();
    if let Some(binding) = pins::lookup(&key).map_err(pin_error)? {
        return local_pin_resolution(binding);
    }
    let complete = is_complete_session_id(input);
    let commit = |writer: &mut pins::PreparedBinding,
                  resolution: crate::agent_names::NameResolution| {
        let resolution = if complete {
            verify_complete_target(input, resolution)?
        } else {
            resolution
        };
        let proposed = Binding {
            peer_id: None,
            cutex_session_id: resolution.cutex_session_id.clone(),
            detail: serde_json::to_value(&resolution).map_err(|_| {
                AskError::new(
                    "persistence_unavailable",
                    "name metadata serialization failed",
                )
            })?,
        };
        note_local_pin_access();
        let stored = writer.bind(&key, &proposed).map_err(pin_error)?;
        local_pin_resolution(stored)
    };
    let member_evidence = assistant_evidence(ctx.caller, tool)?;
    let initial = selected_local_name(ctx, tool, input, scope, member_evidence.as_ref());
    let evidence = match &initial {
        Err(error) if may_resolve_pa(tool, error) => {
            match crate::personal_assistants::project_contacts::LookupEvidence::prepare(
                ctx.caller, input, scope,
            ) {
                Ok(evidence) => Some(evidence),
                Err(error) => {
                    // A concurrent caller could have committed this same key
                    // while our peer request was in flight.
                    if let Some(binding) = pins::lookup(&key).map_err(pin_error)? {
                        return local_pin_resolution(binding);
                    }
                    return Err(evidence_error(error));
                }
            }
        }
        _ => None,
    };
    let mut writer = pins::prepare_binding().map_err(pin_error)?;
    let validate = |writer: &mut pins::PreparedBinding, local: Result<_, AskError>| {
        if let Some(binding) = writer.lookup(&key).map_err(pin_error)? {
            return local_pin_resolution(binding);
        }
        match local {
            Ok(resolution) => commit(writer, resolution),
            Err(error) if may_resolve_pa(tool, &error) => {
                let verified = evidence
                    .as_ref()
                    .ok_or_else(changed_name)?
                    .resolve(ctx.caller, input, scope)
                    .map_err(evidence_error)?;
                let resolution = pa_name(tool, verified.contact.clone().ok_or(error)?)?;
                commit(writer, resolution)
            }
            Err(error) => Err(error),
        }
    };
    // A complete identity cannot be reassigned by a rename. Ordinary
    // selection still checks reachability; business admission revalidates it.
    if complete {
        return validate(&mut writer, initial);
    }
    let path = crate::session::store::cutex_sessions_path().map_err(failure)?;
    crate::session::store::prepare_session_store(&path).map_err(failure)?;
    let authority =
        crate::agent_management::AgentManagementStore::open_default().map_err(failure)?;
    let _fence = name_pin_fence(&authority)?;
    crate::session::store::with_session_store_lock(&path, || {
        Ok((|| {
            // Authority and session fences cover the fresh scope/name snapshot
            // through the durable pin. No message or queue entry is sent here.
            validate(&mut writer, selected_local_name(ctx, tool, input, scope, member_evidence.as_ref()))
        })())
    })
    .map_err(failure)?
}

fn normalize_inner(ctx: &ToolContext<'_>, tool: &str, mut args: Value, preflight: bool,
    action:Option<&str>, notes:&mut Vec<crate::agent_names::RenameNote>) -> Result<Value, AskError> {
    let (tool, canonical) = if super::tools::is_tool(tool) {
        super::tools::canonical(tool, args)
    } else {
        (tool, args)
    };
    args = canonical;
    super::tools::validate_message_route(tool, &args)?;
    let explicit_scope:Option<crate::agent_names::NameScope>=args.get("targetScope").cloned().map(serde_json::from_value).transpose()
        .map_err(|_|super::tools::route_argument_error(tool,"targetScope needs kind project with projectId, or kind unassigned by itself"))?;
    let mut raw=args.clone();
    if let Some(object)=raw.as_object_mut() {object.remove("action_id");}
    let digest=crate::approvals::request_digest(&raw);
    let alarm_action=(tool=="alarm_set").then(||args["alarm_id"].as_str().map(|id|format!("alarm:{id}"))).flatten();
    let selected_action=action.map(str::to_owned).or_else(||args["action_id"].as_str().map(str::to_owned)).or(alarm_action);
    super::tools::check_director_peer_alias(&args)?;
    // ListArgs has no resource selectors. Name/host filters are handled by
    // list_directory. Do not load an AskStore snapshot to resolve zero IDs.
    if tool == super::tools::AGENT_LIST {return Ok(args);}
    // A role address is resolved once by the authority-fenced tools handler, not by names.
    // A cross-host tell carries only `to` (name@host) and inline text: refuse
    // other options precisely, before any local ID resolution.
    if tool == "agent_tell" && args["to"].as_str().is_some_and(|to| to.contains('@')) {
        crate::peers::tells::check_options(&args)?;
        return Ok(args);
    }
    let mut resources=Vec::new();
    for field in ["delegation","follow_up","question","artifact"] {
        if let Some(input)=args[field].as_str() {resources.push(input);}
    }
    for field in ["delegations","attachments"] {
        if let Some(inputs)=args[field].as_array() {resources.extend(inputs.iter().filter_map(Value::as_str));}
    }
    if tool == super::tools::DELEGATION_PROGRESS {
        if let Some(children) = args.pointer("/continuation/wake/children").and_then(Value::as_array) {
            resources.extend(children.iter().filter(|child| child["kind"] == "delegation")
                .filter_map(|child| child["id"].as_str()));
        }
    }
    // Keep canonical IDs before the receipt/business digests. Moving this to
    // a worker would change alias replay semantics. Only these slow tools opt
    // into bounded lock waiting before no-write refusal; their business handler
    // is unchanged. This never retries or replays a business operation.
    let state = if preflight && matches!(tool, "agent_create" | "agent_delegate") {
        ctx.store.lookup_snapshot_with_timeout(&resources, PREFLIGHT_LOOKUP_LOCK_TIMEOUT).map_err(failure)?
            .ok_or_else(|| {
                let mut extra = json!({"retryable":true});
                if let Some(id) = args["action_id"].as_str().filter(|id| !id.is_empty() && id.len() <= 128
                    && id.bytes().all(|c| c.is_ascii_alphanumeric() || b"._:-/@".contains(&c))) {
                    extra["action_id"] = json!(id);
                }
                AskError::new("id_resolution_busy",
                    "This invocation stopped before business admission because the delegation ID lookup lock is busy. Earlier calls with this action_id may already have effects. Retry only with the same action_id; do not create a replacement action.")
                    .with(extra)
            })?
    } else {
        ctx.store.lookup_snapshot(&resources).map_err(failure)?
    };
    // Complete-only reply exception stays in Directory::resolve_tell.
    for field in match tool {
        "agent_delegate" | "agent_pause" | "agent_resume" | "quota_guard" => vec!["target"],
        "agent_tell" | "alarm_set" => vec!["to"],
        "agent_archive" | "agent_restore" | "member_runtime" => vec!["cutex_session_id"],
        "member_replace" => vec!["predecessor_cutex_session_id"],
        _ => vec![],
    } {
        if let Some(input) = args[field].as_str() {
            if matches!(tool, "agent_delegate" | "agent_tell" | "alarm_set") && ctx.facade >= super::tools::FACADE_DIRECTOR_ADDRESS && input.trim().eq_ignore_ascii_case("director") { continue; }
            if !matches!(tool, "agent_delegate" | "agent_tell" | "alarm_set") && input.trim().eq_ignore_ascii_case("director") { return Err(AskError::new("director_alias_unsupported", "Role addresses are not identity/resource selectors")); }
            if matches!(tool, "agent_delegate" | "agent_tell") && input.contains('@') { continue; }
            if tool == "alarm_set" && input.contains('@') { return Err(AskError::new("remote_unsupported", "alarms are local to a host: set it for an agent on this host")); }
            if input.contains('@') { return Err(AskError::new("remote_unsupported", "only agent_delegate and agent_tell support other hosts")); }
            // Management tools: a complete session id passes through
            // unchanged. The management provider owns authority, archived
            // state and idempotent replay; resolving it here would turn an
            // exact retry against an already archived/replaced target into
            // `recipient_archived` before its receipt can be returned.
            if matches!(tool, "agent_archive" | "agent_restore" | "member_runtime" | "member_replace")
                && is_complete_session_id(input)
                && !(preflight&&ctx.facade>=super::tools::FACADE_AGENT_NAMES)
            {
                args[field] = json!(input.trim());
                continue;
            }
            let resolution=pinned_name(ctx,tool,input,explicit_scope.as_ref(),selected_action.as_deref(),&digest,preflight)
                .map_err(|mut e| { if tool=="agent_delegate" && e.code=="id_not_found" { let suggestions=crate::peers::asks::suggestions(input); if !suggestions.is_empty() { if !e.extra.is_object(){e.extra=json!({});}e.extra["suggestions"]=json!(suggestions); } } e })?;
            notes.extend(resolution.rename_notes);
            args[field] = json!(resolution.cutex_session_id);
        }
    }
    for field in ["delegation", "follow_up"] {
        if let Some(input) = args[field].as_str() {
            let kinds = if tool == "delegation_read" && field == "delegation" {
                vec![Kind::Ask, Kind::Document]
            } else {
                vec![Kind::Ask]
            };
            let supervised = if tool == "delegation_read" && field == "delegation"
                && ["artifact", "cursor", "revision"].iter().all(|key| args[*key].is_null())
            {
                super::tools::supervised_delegations(ctx, &state)
            } else {
                Default::default()
            };
            args[field] = json!(resolve_with_supervision(ctx, &state, input, &kinds, None, &supervised).map_err(|error| {
                if tool == "delegation_read" && field == "delegation" && error.code == "id_not_found" {
                    super::tools::delegation_unavailable("id_not_found")
                } else {
                    error
                }
            })?);
        }
    }
    if tool == super::tools::DELEGATION_PROGRESS {
        if let Some(input) = args.pointer("/continuation/expectedAttemptId").and_then(Value::as_str) {
            // Exact occurrence tokens are never shortened/resolved as IDs.
            // Normalize only the public delegation prefix, before action digests.
            let canonical = crate::short_ids::stored_id(input);
            args["continuation"]["expectedAttemptId"] = json!(canonical);
        }
        if let Some(children) = args.pointer_mut("/continuation/wake/children").and_then(Value::as_array_mut) {
            for child in children {
                if child["kind"] == "delegation" {
                    if let Some(input) = child["id"].as_str() {
                        child["id"] = json!(resolve(ctx, &state, input, &[Kind::Ask], None)?);
                    }
                }
            }
        }
    }
    if let Some(inputs) = args.get_mut("delegations").and_then(Value::as_array_mut) {
        for input in inputs {
            if let Some(value) = input.as_str() {
                *input = json!(resolve(ctx, &state, value, &[Kind::Ask], None)?);
            }
        }
    }
    if let Some(input) = args["question"].as_str() {
        args["question"] = json!(resolve(ctx, &state, input, &[Kind::Question], None)?);
    }
    if tool == "read_overlength_content" {
        if let Some(input) = args["id"].as_str() {
            // Keep the file-path / other-kind guidance: only a doc- id (or
            // a bare hex fragment of one) goes through the resolver.
            let q = crate::short_ids::query(input);
            if !q.valid_hex || q.kind.is_some_and(|kind| kind != Kind::Document) {
                return Err(super::tools::invalid(super::tools::NOT_A_DOCUMENT_ID));
            }
            args["id"] = json!(resolve(ctx, &state, input, &[Kind::Document], None)?);
        }
    }
    if let Some(input) = args["artifact"].as_str() {
        args["artifact"] = json!(resolve(
            ctx,
            &state,
            input,
            &[Kind::Artifact],
            args["delegation"].as_str()
        )?);
    }
    if let Some(inputs) = args.get_mut("attachments").and_then(Value::as_array_mut) {
        for input in inputs {
            if let Some(value) = input.as_str() {
                if !value.starts_with("cutex:attachment/") {
                    *input = json!(resolve(ctx, &state, value, &[Kind::Artifact], None)?);
                }
            }
        }
    }
    if !matches!(tool,"agent_delegate"|"agent_tell"|"agent_name_history") {
        if let Some(object)=args.as_object_mut() {object.remove("targetScope");}
    }
    Ok(args)
}

/// `cutex.` followed by a full 128-bit id (dashes optional), never a
/// prefix, suffix or name.
fn is_complete_session_id(input: &str) -> bool {
    let q = crate::short_ids::query(input);
    q.kind == Some(Kind::Session) && !q.suffix_only && q.valid_hex && q.hex.len() == 32
}

/// Fenced facade preflight. It returns canonical arguments, not a management
/// receipt; named targets are durably pinned before business dispatch.
pub fn handle(ctx: &ToolContext<'_>, body: &[u8]) -> Value {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        tool: String,
        arguments: Value,
    }
    let request: Request = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => {
            return AskError::new("invalid_arguments", "expected tool and arguments").to_json()
        }
    };
    if !ctx.wait && matches!(request.tool.as_str(), super::tools::DELEGATION_WAIT | "agent_wait") {
        // Let execution return its wait-disabled response before resolving stale IDs.
        return json!({"ok":true,"arguments":request.arguments});
    }
    let mut notes=Vec::new();
    // The legacy name and its action discriminator remain on the second
    // (authenticated dispatch) hop. Canonicalization removes it for stop.
    let legacy_stop = request.tool == "ask_close" && request.arguments["outcome"] == "stop";
    match normalize_inner(ctx, &request.tool, request.arguments, true,None,&mut notes) {
        Ok(mut arguments) => {
            if legacy_stop {
                arguments["outcome"] = json!("stop");
            }
            let mut response=json!({"ok":true,"arguments":arguments});
            if ctx.facade>=super::tools::FACADE_AGENT_NAMES&&!notes.is_empty() {response["resolutionNotes"]=json!(notes);}
            response
        },
        Err(error) => error.to_json(),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::asks::{
        scheduler::tests::world,
        store::tests::{new_ask, temp_store, REQUESTER, TARGET},
        tools,
    };
    use chrono::Utc;

    #[test]
    fn message_route_preflight_refuses_before_resolving_an_address() {
        context("message-route-preflight", |ctx| {
            let arguments = json!({
                "to":"unknown@fixture",
                "targetRef":{"kind":"projectDirector","projectId":"fixture"},
                "text":"note"
            });
            let request = json!({"tool":"agent_tell","arguments":arguments});
            let result = handle(ctx, request.to_string().as_bytes());
            assert_eq!(result["status"], "no_write");
            assert_eq!(result["code"], "invalid_arguments");
            assert!(result["detail"].as_str().unwrap().starts_with("Nothing was sent."));
        });
    }

    #[test]
    fn remote_address_retries_never_access_local_target_pins() {
        context("remote-pins-skip",|ctx| {
            let ctx=ToolContext {facade:tools::FACADE_AGENT_NAMES,..*ctx};
            let args=json!({"target":"Worker@remote","text":"remote brief","action_id":"remote-pins-skip",
                "targetScope":{"kind":"project","projectId":"remote-project"}});
            let before=LOCAL_PIN_ACCESSES.with(|count|count.get());
            for _ in 0..2 {assert_eq!(normalize(&ctx,"agent_delegate",args.clone()).unwrap(),args);}
            assert_eq!(LOCAL_PIN_ACCESSES.with(|count|count.get()),before);
        });
    }

    #[test]
    fn local_name_retry_keeps_the_first_sid_after_caller_scope_changes() {
        use crate::agent_names::{NameScope,RenameRequest};
        use crate::agent_bus::boundary::AgentBoundary;
        use crate::config::agent_security::{AgentSecurityConfig,CrossProjectAccess};
        let (mut world,_world_dir)=world("name-pin-scope");
        let (store,store_dir)=temp_store("name-pin-scope");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let a=format!("cutex.{}",uuid::Uuid::new_v4());
        let b=format!("cutex.{}",uuid::Uuid::new_v4());
        let old=format!("Old-{}",uuid::Uuid::new_v4());
        let new=format!("New-{}",uuid::Uuid::new_v4());
        let mut security=AgentSecurityConfig::default();security.cross_project=CrossProjectAccess::Host;
        world.directory.boundary=AgentBoundary::new(&security,Default::default(),Default::default());
        world.directory.agents.get_mut(REQUESTER).unwrap().project=Some("pin-a".into());
        for (id,name,project) in [(&a,&new,"pin-a"),(&b,&old,"pin-b")] {
            let mut agent=crate::asks::directory::tests::agent(id,name);agent.project=Some(project.into());
            world.directory.agents.insert(id.clone(),agent);
        }
        let path=crate::session::store::cutex_sessions_path().unwrap();
        let mut record=crate::session::model::CutexSessionRecord::new(a.clone(),None,"host".into(),"/workspace".into(),None).unwrap();
        record.formal_agent_name=Some(old.clone());record.agent_enabled=true;
        crate::session::store::with_locked_session_rows(&path,|rows|{rows.insert_session(&a,record);rows.commit()?;Ok(())}).unwrap();
        crate::session::store::rename_formal_name_at(&path,&a,&RenameRequest {request_id:uuid::Uuid::new_v4().to_string(),expected_revision:1,name:new},
            &NameScope::for_project(Some("pin-a")),None,"human-management").unwrap();
        let send=|_:&tools::TellSend<'_>|Ok(json!({"ok":true}));
        let chain=|_:&str,_:&str,_:&str|None;let clock=Utc::now;let sleep=||();
        let call=|world:&crate::asks::scheduler::tests::FakeWorld,args:Value| {
            let ctx=ToolContext {store:&store,world,caller:REQUESTER,now:Utc::now(),send:&send,wake_chain:&chain,
                clock:&clock,sleep:&sleep,wait:true,facade:tools::FACADE_AGENT_NAMES};
            normalize_with_notes(&ctx,"agent_delegate",args,None).unwrap()
        };
        let args=json!({"target":old,"text":"do not retain this brief in a target pin","action_id":uuid::Uuid::new_v4().to_string()});
        let first=call(&world,args.clone());assert_eq!(first.0["target"],a);assert_eq!(first.1.len(),1);
        world.directory.agents.get_mut(REQUESTER).unwrap().project=Some("pin-b".into());
        let replay=call(&world,args.clone());assert_eq!(replay.0["target"],a);assert_eq!(replay.1,first.1);
        let mut next=args;next["action_id"]=json!(uuid::Uuid::new_v4().to_string());
        assert_eq!(call(&world,next).0["target"],b);
        crate::session::store::with_locked_session_rows(&path,|rows|{rows.remove_session(&a);rows.commit()?;Ok(())}).unwrap();
    }

    #[test]
    fn old_ask_close_stop_keeps_its_discriminator_through_preflight() {
        context("legacy-stop-preflight", |ctx| {
            let (ask, _) = ctx.store.with_state(|state| state.create_ask(
                new_ask("legacy-stop-preflight", "work"), ctx.now,
            )).unwrap().unwrap();
            let request = json!({"tool": "ask_close", "arguments": {
                "ask": ask.ask_id, "outcome": "stop"
            }});
            let preflight = handle(ctx, &serde_json::to_vec(&request).unwrap());
            assert_eq!(preflight["ok"], true, "{preflight}");
            let (tool, args) = super::super::tools::canonical("ask_close", preflight["arguments"].clone());
            assert_eq!(tool, "delegation_stop");
            assert_eq!(args["delegation"], ask.ask_id);
            assert!(args.get("outcome").is_none());
        });
    }

    #[test]
    fn designated_director_can_resolve_its_question_without_whole_delegation_access(){
        context("question-role-visibility",|ctx|{
            let mut new=new_ask("question-only","private delegation brief");
            let original="cutex.00000000-0000-0000-0000-0000000000c1";
            new.requester=super::super::model::Requester::Agent{cutex_session_id:original.into(),name:None};
            let (ask,_)=ctx.store.with_state(|state|state.create_ask(new,ctx.now)).unwrap().unwrap();
            super::super::model::route::pin(&ask.ask_id,super::super::model::route::Pin{controller:Err("handover_pending_review"),history:vec![original.into()],questions:Some(ctx.caller.into())});
            let question="q-abcdef12345600000000000000000000";
            ctx.store.with_state(|state|{let record=serde_json::from_value(json!({"questionId":question,"askId":ask.ask_id,"attempt":1,"runtimeGeneration":1,"native":{"threadId":"fixture","turnId":"fixture","itemId":"fixture","requestId":1},"questions":[],"route":"requester","state":"open","createdAt":ctx.now.to_rfc3339()})).unwrap();state.questions.insert(question.into(),record);}).unwrap();
            assert_eq!(normalize(ctx,"question_answer",json!({"question":"q-abcdef"})).unwrap()["question"],question);
            assert_eq!(normalize(ctx,"delegation_read",json!({"delegation":ask.ask_id})).unwrap_err().code,"id_not_found");
        });
    }

    pub(crate) fn context<T>(label: &str, f: impl FnOnce(&ToolContext<'_>) -> T) -> T {
        let (store, _store_dir) = temp_store(label);
        let _instance = crate::config::instance::scoped_test_selection(
            crate::config::instance::Selection::Custom(store.dir().join("instance")),
        );
        let (world, _world_dir) = world(label);
        let send = |_: &tools::TellSend<'_>| Ok(json!({"ok":true}));
        let chain = |_: &str, _: &str, _: &str| None;
        let clock = Utc::now;
        let sleep = || ();
        f(&ToolContext {
            store: &store,
            world: &world,
            caller: REQUESTER,
            now: Utc::now(),
            send: &send,
            wake_chain: &chain,
            clock: &clock,
            sleep: &sleep,
            wait: true,
            facade: tools::FACADE_DELEGATIONS,
        })
    }

    #[test]
    fn history_read_preserves_explicit_name_scope_without_creating_a_target_pin() {
        context("history-scope",|ctx| {
            let input=json!({"target":"old-name","targetScope":{"kind":"project","projectId":"history-project"},"limit":7});
            assert_eq!(normalize(ctx,tools::AGENT_NAME_HISTORY,input.clone()).unwrap(),input);
        });
    }

    #[test]
    fn canonical_arguments_precede_once_and_facade_action_digest() {
        context("short-once", |ctx| {
            let (ask, _) = ctx
                .store
                .with_state(|state| state.create_ask(new_ask("seed", "brief"), ctx.now))
                .unwrap()
                .unwrap();
            let question = "q-abcdef12345600000000000000000000";
            let hidden_question = "q-fedcba12345600000000000000000000";
            ctx.store.with_state(|state| {
                for (id,ask_id) in [(question,ask.ask_id.as_str()),(hidden_question,"ask-11111111111111111111111111111111")] {
                    let record=serde_json::from_value(json!({"questionId":id,"askId":ask_id,"attempt":1,"runtimeGeneration":1,"native":{"threadId":"fixture","turnId":"fixture","itemId":"fixture","requestId":1},"questions":[],"route":"requester","state":"open","createdAt":ctx.now.to_rfc3339()})).unwrap();
                    state.questions.insert(id.into(),record);
                }
            }).unwrap();
            assert_eq!(
                normalize(ctx, "question_answer", json!({"question":"q-abcdef"})).unwrap()
                    ["question"],
                question
            );
            assert_eq!(
                normalize(ctx, "question_answer", json!({"question":"q-fedcba"}))
                    .unwrap_err()
                    .code,
                "id_not_found"
            );
            let index = universe(ctx).unwrap();
            let short = index.short(&ask.ask_id, 6);
            let full = normalize(ctx, "delegation_stop", json!({"delegation":ask.ask_id})).unwrap();
            let small = normalize(ctx, "delegation_stop", json!({"delegation":short})).unwrap();
            assert_eq!(full, small);
            let runtime = crate::role_revision::RuntimeAgentId::new("short-fixture").unwrap();
            let id = |args: &Value| {
                crate::agent_bus::mcp::derive_action_id(
                    &json!({"_meta":{"callId":"stable"}}),
                    "rpc-1",
                    &runtime,
                    1,
                    "thread",
                    "delegation_stop",
                    args,
                )
            };
            assert_eq!(id(&full), id(&small));
            let call = |args: Value| {
                tools::handle(
                    ctx,
                    json!({"tool":"delegation_stop","arguments":args,"action_id":"same-stop"})
                        .to_string()
                        .as_bytes(),
                )
            };
            let first = call(json!({"delegation":short}));
            let second = call(json!({"delegation":ask.ask_id}));
            assert_eq!(first["ok"], true, "{first}");
            assert_eq!(first, second);
            assert!(ctx.store.snapshot().unwrap().asks.contains_key(&ask.ask_id));
            for (tool, key) in [
                ("agent_delegate", "target"),
                ("agent_tell", "to"),
                ("alarm_set", "to"),
                ("agent_archive", "cutex_session_id"),
                ("member_runtime", "cutex_session_id"),
                ("member_replace", "predecessor_cutex_session_id"),
            ] {
                for input in ["KiMi", "cutex.…0000b1", TARGET] {
                    assert_eq!(
                        normalize(ctx, tool, json!({key:input})).unwrap()[key],
                        TARGET
                    );
                }
            }
        });
    }

    /// An exact retry of agent_archive / member_* after response_uncertain
    /// must reach the management provider (and its idempotent receipt) even
    /// though the target is archived by the first attempt. Short forms and
    /// names of an archived agent still do not resolve, and messaging tools
    /// keep refusing an archived recipient.
    #[test]
    fn management_tools_pass_complete_ids_of_archived_targets_through() {
        let (mut world, _world_dir) = world("short-archived");
        world.directory.agents.get_mut(TARGET).unwrap().archived = true;
        let (store, _store_dir) = temp_store("short-archived");
        let send = |_: &tools::TellSend<'_>| Ok(json!({"ok":true}));
        let chain = |_: &str, _: &str, _: &str| None;
        let clock = Utc::now;
        let sleep = || ();
        let ctx = ToolContext {
            store: &store,
            world: &world,
            caller: REQUESTER,
            now: Utc::now(),
            send: &send,
            wake_chain: &chain,
            clock: &clock,
            sleep: &sleep,
            wait: true,
            facade: tools::FACADE_DELEGATIONS,
        };
        let spaced = format!("  {TARGET} ");
        for (tool, key) in [
            ("agent_archive", "cutex_session_id"),
            ("member_runtime", "cutex_session_id"),
            ("member_replace", "predecessor_cutex_session_id"),
        ] {
            for input in [TARGET, spaced.as_str()] {
                assert_eq!(
                    normalize(&ctx, tool, json!({key:input})).unwrap()[key],
                    TARGET,
                    "{tool}"
                );
            }
            for input in ["KiMi", "cutex.…0000b1", "…00000000b1"] {
                assert!(normalize(&ctx, tool, json!({key:input})).is_err(), "{tool} {input}");
            }
        }
        assert_eq!(
            normalize(&ctx, "agent_delegate", json!({"target":TARGET}))
                .unwrap_err()
                .code,
            "recipient_archived"
        );
        assert_eq!(
            normalize(&ctx, "agent_tell", json!({"to":TARGET}))
                .unwrap_err()
                .code,
            "recipient_archived"
        );
    }

    #[test]
    fn document_ask_ambiguity_and_artifact_scope_never_expose_other_objects() {
        context("short-scope", |ctx| {
            let documents = ctx.world.document_store().unwrap();
            let doc = documents
                .put(
                    crate::documents::tests::new_doc("private long result", &[REQUESTER]),
                    1 << 30,
                    ctx.now,
                )
                .unwrap();
            let hex = doc.document_id.strip_prefix("doc-").unwrap();
            let mut seed = new_ask("seed", "brief");
            seed.ask_id = Some(format!("ask-{hex}"));
            let (ask, _) = ctx
                .store
                .with_state(|state| state.create_ask(seed, ctx.now))
                .unwrap()
                .unwrap();
            let error =
                normalize(ctx, "delegation_read", json!({"delegation":&hex[..6]})).unwrap_err();
            assert_eq!(error.code, "id_ambiguous");
            assert_eq!(error.extra["candidates"].as_array().unwrap().len(), 2);
            assert_eq!(
                normalize(
                    ctx,
                    "read_overlength_content",
                    json!({"id":format!("doc-{}",&hex[..6])})
                )
                .unwrap()["id"],
                doc.document_id
            );
            let hidden = documents
                .put(
                    crate::documents::tests::new_doc("secret", &[TARGET]),
                    1 << 30,
                    ctx.now,
                )
                .unwrap();
            assert_eq!(
                normalize(
                    ctx,
                    "read_overlength_content",
                    json!({"id":hidden.document_id})
                )
                .unwrap_err()
                .code,
                "id_not_found"
            );
            let art = ctx
                .store
                .put_artifact(b"attached", "text/plain", &[], Some(&ask.ask_id), ctx.now)
                .unwrap();
            let other = ctx
                .store
                .put_artifact(
                    b"elsewhere",
                    "text/plain",
                    &[REQUESTER.to_string()],
                    None,
                    ctx.now,
                )
                .unwrap();
            let short = universe(ctx).unwrap().short(&art, 6);
            assert_eq!(
                normalize(
                    ctx,
                    "delegation_read",
                    json!({"delegation":ask.ask_id,"artifact":short})
                )
                .unwrap()["artifact"],
                art
            );
            assert_eq!(
                normalize(
                    ctx,
                    "delegation_read",
                    json!({"delegation":ask.ask_id,"artifact":other})
                )
                .unwrap_err()
                .code,
                "id_not_found"
            );
            let result = tools::handle(
                ctx,
                json!({"tool":"agent_list","arguments":{"include_offline":true},"action_id":"list"})
                    .to_string()
                    .as_bytes(),
            );
            assert_eq!(result["agents"][0]["id"], "cutex.…0000b1");
            assert_eq!(result["agents"][0]["name"], "Kimi");
        });
    }
}

#[cfg(test)]
#[path = "short_ids_preflight_tests.rs"]
mod preflight_tests;

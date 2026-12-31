//! Agent tools `artifact_publish` / `artifact_list` / `artifact_read`
//! (contract "MCP tools"). Served on the Agent Bus delegation route
//! (`/api/asks/v1`) next to the asks tools: the MCP fence gives the caller,
//! arguments never carry identity, and provenance (turn, delegation,
//! runtime generation, profile / model) comes from the server side.
//!
//! Read rule: own project/session, plus a PA's current selected projects.
//! Anything outside those scopes looks like an unknown artifact.

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};

use super::host::ArtifactHost;
use super::publish::{PublishError, PublishRequest};
use super::store::{ArchiveAuthority, ArchiveBatch, Archived, ListFilter};
use super::{ArtifactSummary, Producer, Scope};
use crate::asks::tools::ToolRuntime;

pub const ARTIFACT_PUBLISH: &str = "artifact_publish";
pub const ARTIFACT_LIST: &str = "artifact_list";
pub const ARTIFACT_READ: &str = "artifact_read";
pub const ARTIFACT_NOTIFY_READERS: &str = "artifact_notify_readers";
pub const ARTIFACT_READERS: &str = "artifact_readers";
pub const ARTIFACT_ARCHIVE: &str = "artifact_archive";
pub const TOOLS: &[&str] = &[ARTIFACT_PUBLISH, ARTIFACT_LIST, ARTIFACT_READ, ARTIFACT_NOTIFY_READERS, ARTIFACT_READERS, ARTIFACT_ARCHIVE];
/// Page size of `artifact_read` (as `read_overlength_content`).
pub const PAGE_BYTES: usize = crate::documents::PAGE_BYTES;
const LIST_DEFAULT: usize = 20;
const LIST_MAX: usize = 50;
const ARCHIVE_BATCH_MAX: usize = 100;

pub fn is_tool(name: &str) -> bool {
    TOOLS.contains(&name)
}

const ACTION_ID: &str = "Idempotency key. Optional: a default is derived from this call and the file's current state. Reuse the echoed action_id when retrying after response_uncertain.";

/// Tool definitions worded for `runtime`.
pub fn definitions(runtime: ToolRuntime) -> Vec<Value> {
    let (reply, files) = match runtime {
        ToolRuntime::Codex => ("your final message", "your shell or file tools"),
        ToolRuntime::Claude => ("your reply", "your Read tool"),
    };
    vec![
        json!({"name": ARTIFACT_PUBLISH,
            "description": format!("Publish a file the owner will open or keep: a report, figure, page, or file to download. An artifact is a durable, versioned deliverable. For status updates, short answers, test summaries and logs, reply in chat or give the existing file path; those do not need a separate artifact. Cite the returned markdown link in {reply}. After changing a deliverable, publish it under the same name to add a version (unchanged content adds nothing). Relative paths start at your working directory, or your project's workspace if no working directory is set. Files must be in your working directory, your own registered project, personal assistant or private scratch workspace, or a writable root. Inside the Cutex home, only your verified workspace is available. Credential files and Git internals are refused. In a project the artifact belongs to the project; otherwise to you. show defaults to false. Use show: true only when the owner should view the deliverable now; a self-contained HTML, SVG, PNG or Markdown file opens beside the conversation, and republishing updates that view. Real servers, multi-file sites and pages needing a backend use service_register."),
            "inputSchema": {"type": "object", "properties": {
                "path": {"type": "string", "minLength": 1, "maxLength": 4096, "description": "The file: absolute, or relative to your working directory."},
                "name": {"type": "string", "maxLength": super::MAX_NAME_CHARS, "description": "Artifact name (default: the path relative to the project workspace, else your working directory). The same name publishes a new version of the same artifact."},
                "notifyReaders": {"type":"boolean","description":"True queues quiet notes for recent readers of this new version. False skips notes. Omit to get a hint if recent readers exist."},
                "kind": {"type": "string", "enum": super::KINDS, "description": "Default: from the file type."},
                "note": {"type": "string", "maxLength": super::MAX_NOTE_CHARS, "description": "What this version is or what changed."},
                "audience": {"type":"string","enum":["owner","team"],"description":"Mark owner when the owner must read the result or decide something. Use team for reviews and evidence between members (default for new artifacts)."},
                "agenda": {"type":"string","minLength":1,"maxLength":256,"description":"Agenda ID or exact name in this artifact’s project, or none to skip attaching. If omitted, inherit the agenda of the verified delegation you are handling. Attachment requires the same permission as agenda op=attach. Existing attachments follow the latest version."},
                "purpose": {"type":"string","enum":["report","deliverable","preview","evidence"],"description":"Report: findings for a reader. Deliverable: the requested output. Preview: a page or draft to look at. Evidence: supporting logs or data."},
                "show": {"type": "boolean", "description": "Open it beside your conversation in the owner's desktop app now (default false). Rate limited: shown is false with reason rate_limited when you show too often; the publish still succeeds."},
                "action_id": {"type": "string", "maxLength": 128, "description": ACTION_ID}
            }, "required": ["path"], "additionalProperties": false}}),
        json!({"name": ARTIFACT_LIST,
            "description": "List artifacts you can read, newest first: your project's (scope project, the default in a project; Personal Assistants also include their currently selected projects) or your own (scope mine: your own scope and readable project artifacts you produced). Each item has a ref (af-…@<version>) for artifact_read.",
            "inputSchema": {"type": "object", "properties": {
                "scope": {"type": "string", "enum": ["project", "mine"]},
                "q": {"type": "string", "maxLength": 200, "description": "Text in the name or the latest note."},
                "kind": {"type": "string", "enum": super::KINDS},
                "archived": {"type":"boolean","description":"True lists archived artifacts. False or omitted lists active artifacts. Each result includes the latest version’s bytes and storage (blob or external)."},
                "limit": {"type": "integer", "minimum": 1, "maximum": LIST_MAX, "description": "Default 20."}
            }, "additionalProperties": false}}),
        json!({"name": ARTIFACT_READ,
            "description": format!("Read a text artifact one page (up to 8 KB) at a time; binary artifacts (images, PDFs) return their metadata only. ref: af-…@<version> or af-…@latest, or a cutex:artifact/… link. This reads artifacts, not files: to read files, use {files}."),
            "inputSchema": {"type": "object", "properties": {
                "ref": {"type": "string", "minLength": 1, "maxLength": 200, "description": "af-<32 hex>@<version>, af-…@latest or cutex:artifact/<ref>."},
                "cursor": {"type": "integer", "minimum": 0, "description": "Byte offset. Omit it for the first page; to continue, pass next_cursor from the previous result (null means you have reached the end)."}
            }, "required": ["ref"], "additionalProperties": false}}),
        json!({"name": ARTIFACT_NOTIFY_READERS,
            "description": "Queue quiet notes for recent readers and open delegation handlers for one version of an artifact you published or whose project you direct.",
            "inputSchema": {"type":"object","properties":{
                "ref":{"type":"string","description":"Pinned af-…@<version>"},
                "note":{"type":"string","description":"Optional note. Requests above 2000 characters after trimming return noteLimit."},
                "statusOnly":{"type":"boolean","description":"Read the saved request status and note without queueing a notification."}
            },"required":["ref"],"additionalProperties":false}}),
        json!({"name": ARTIFACT_READERS,
            "description": "List recent readers of a project artifact as its current Director.",
            "inputSchema":{"type":"object","properties":{
                "artifactId":{"type":"string"},
                "cursor":{"type":"integer","minimum":1}
            },"required":["artifactId"],"additionalProperties":false}}),
        json!({"name": ARTIFACT_ARCHIVE,
            "description": "Hide or restore project artifacts. Give exactly one of artifactId and artifactIds. A current Director may manage all artifacts in their project. Members may manage artifacts they originally published in their project. Each reference selects the whole artifact and all versions. Archiving hides it from the active list and is reversible. It does not free capacity. To free capacity the owner can delete artifacts in the desktop app, or raise the store limit to allow more files.",
            "inputSchema":{"type":"object","properties":{
                "artifactId":{"type":"string","minLength":1,"maxLength":200,"description":"Artifact ID, ref as accepted by artifact_read, or cutex:artifact link."},
                "artifactIds":{"type":"array","minItems":1,"maxItems":ARCHIVE_BATCH_MAX,"items":{"type":"string","minLength":1,"maxLength":200},"description":"Batch of artifact refs. Results are returned in input order."},
                "archived":{"type":"boolean","description":"True archives. False restores."},
                "expectedRevision":{"type":"integer","minimum":1,"description":"Optional revision check, applied separately to every entry."},
                "action_id":{"type":"string","maxLength":128,"description":"Idempotency key. Optional. Reuse the returned action_id when retrying the same request."}
            },"required":["archived"],"additionalProperties":false},
            "annotations":{"destructiveHint":false,"idempotentHint":true}}),
    ]
}

/// Who is calling, from the server side.
#[derive(Clone, Debug, Default)]
pub struct Caller {
    pub session: String,
    pub name: Option<String>,
    pub profile: Option<String>,
    pub model: Option<String>,
    pub runtime_generation: Option<u64>,
    pub project: Option<String>,
    pub turn_id: Option<String>,
    pub ask_id: Option<String>,
}

impl Caller {
    fn scope(&self) -> Scope {
        Scope::of_session(&self.session, self.project.as_deref())
    }

    /// Scopes this agent may read.
    fn readable(&self) -> Vec<Scope> {
        let mut projects = crate::personal_assistants::resource_access::projects(&self.session);
        projects.extend(self.project.iter().cloned());
        let mut scopes: Vec<_> = projects.into_iter().map(Scope::project).collect();
        scopes.push(Scope::session(&self.session));
        scopes
    }

    pub(crate) fn may_read(&self, scope: &Scope) -> bool {
        self.readable().contains(scope)
    }

    fn producer(&self) -> Producer {
        Producer {
            kind: "agent".into(),
            session_id: Some(self.session.clone()),
            display_name: self.name.clone(),
            runtime_generation: self.runtime_generation,
            turn_id: self.turn_id.clone(),
            ask_id: self.ask_id.clone(),
            profile: self.profile.clone(),
            model: self.model.clone(),
            attribution: None,
            candidates: Vec::new(),
        }
    }
}

fn refusal(code: &str, detail: impl Into<String>) -> Value {
    json!({"ok": false, "status": "no_write", "code": code, "detail": detail.into()})
}

fn failure(code: &str, detail: impl Into<String>) -> Value {
    json!({"ok": false, "code": code, "detail": detail.into()})
}

fn arguments<T: for<'de> Deserialize<'de>>(args: Value) -> Result<T, String> {
    serde_json::from_value(if args.is_null() { json!({}) } else { args }).map_err(|error| crate::asks::truncate_chars(&error.to_string(), 300))
}

/// Handle one call (pure apart from the host).
pub fn handle(host: &dyn ArtifactHost, caller: &Caller, tool: &str, args: Value, action_id: &str, now: DateTime<Utc>) -> Value {
    match tool {
        ARTIFACT_PUBLISH => publish(host, caller, args, action_id, now),
        ARTIFACT_LIST => list(host, caller, args),
        ARTIFACT_READ => read(host, caller, args, now),
        ARTIFACT_NOTIFY_READERS => notify_readers(host, caller, args, now),
        ARTIFACT_READERS => readers(host, caller, args, now),
        ARTIFACT_ARCHIVE => archive(host, caller, args, action_id, now),
        other => failure("unknown_tool", format!("{other} is not an artifact tool")),
    }
}

/// The Agent Bus delegation route's entry point.
pub fn handle_from_asks(
    ctx: &crate::asks::tools::ToolContext<'_>,
    tool: &str,
    args: Value,
    action_id: &str,
    turn_id: Option<String>,
) -> Value {
    let info = ctx.world.directory().ok().and_then(|directory| directory.get(ctx.caller).cloned());
    let state = ctx.store.peek().ok().flatten();
    let lease = state.as_ref().and_then(|state| state.leases.get(ctx.caller));
    let ask_id = lease.and_then(|lease| match &lease.holder {
        crate::asks::model::LeaseHolder::Ask { ask_id, .. } => Some(ask_id.clone()),
        _ => None,
    });
    // The call's own turn (Codex `_meta`), else the running turn cutex saw.
    let turn_id = turn_id
        .filter(|turn| !turn.trim().is_empty())
        .or_else(|| state.as_ref().and_then(|state| state.presence.get(ctx.caller).and_then(|presence| presence.turn_id.clone())))
        .or_else(|| lease.and_then(|lease| lease.turn_id.clone()));
    let caller = Caller {
        session: ctx.caller.to_string(),
        name: info.as_ref().and_then(|info| info.name.clone()),
        profile: info.as_ref().and_then(|info| info.profile.clone()),
        model: info.as_ref().and_then(|info| info.model.clone()),
        runtime_generation: info.as_ref().map(|info| info.runtime_generation).filter(|generation| *generation > 0),
        project: info.as_ref().and_then(|info| info.project.clone()),
        turn_id,
        ask_id,
    };
    match ctx.world.artifact_host() {
        Some(host) => handle(host, &caller, tool, args, action_id, ctx.now),
        None => handle(&super::host::BusHost { asks: ctx.store }, &caller, tool, args, action_id, ctx.now),
    }
}

fn publish(host: &dyn ArtifactHost, caller: &Caller, args: Value, action_id: &str, now: DateTime<Utc>) -> Value {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Args {
        path: String,
        #[serde(default)]
        name: Option<String>,
        #[serde(default)]
        kind: Option<String>,
        audience: Option<String>,
        agenda: Option<String>,
        purpose: Option<String>,
        #[serde(default)]
        note: Option<String>,
        #[serde(default)]
        show: bool,
        #[serde(rename = "notifyReaders")]
        notify_readers: Option<bool>,
    }
    let mut action_id = action_id.to_string();
    let result = (|| -> Result<Value, Value> {
        let args: Args = arguments(args).map_err(|error| refusal("invalid_arguments", error))?;
        let paths = host.session_paths(&caller.session);
        let project_root = caller.project.as_deref().and_then(|project| host.project_root(project));
        let mut roots: Vec<std::path::PathBuf> = Vec::new();
        roots.extend(paths.cwd.clone());
        roots.extend(paths.writable_roots.iter().cloned());
        let mut name_bases = Vec::new();
        name_bases.extend(project_root.clone());
        name_bases.extend(paths.cwd.clone());
        let mut private_workspaces: Vec<_> = super::paths::PrivateWorkspace::for_session(&caller.session).into_iter().collect();
        if let Some(cwd) = paths.cwd.as_deref() {
            private_workspaces.extend(super::paths::PrivateWorkspace::for_scratch(&caller.session, cwd));
        }
        if let Some((project, root)) = caller.project.as_deref().zip(project_root.as_deref()) {
            if host.session_project(&caller.session).as_deref() == Some(project) {
                private_workspaces.push(super::paths::PrivateWorkspace::for_project(&caller.session, project, root));
            }
        }
        for workspace in &private_workspaces {
            roots.push(workspace.root().to_path_buf());
            name_bases.push(workspace.root().to_path_buf());
        }
        let base = paths.cwd.or(project_root);
        let request = PublishRequest {
            notify_readers: args.notify_readers == Some(true),
            scope: caller.scope(),
            path: args.path.clone(),
            base,
            roots,
            private_workspaces,
            name_bases,
            name: args.name.clone(),
            kind: args.kind.clone(),
            audience: args.audience.clone(),
            purpose: args.purpose.clone(),
            note: args.note.clone(),
            producer: caller.producer(),
        };
        let resolved = super::paths::resolve_with_workspaces(&request.path, request.base.as_deref(), &request.roots, &request.private_workspaces).map_err(|error| match error {
            super::paths::PathError::Invalid(detail) => refusal("invalid_arguments", detail),
            super::paths::PathError::Forbidden(detail) => refusal("artifact_path_forbidden", detail),
            super::paths::PathError::Busy(detail) => refusal("persistence_unavailable", detail),
        })?;
        // The derived default follows the file: the same call after the
        // file changed in the same turn is a new action.
        let fingerprint = format!("{}|{}|{}", resolved.display(), resolved.bytes, resolved.mtime_ms.unwrap_or_default());
        if action_id.starts_with("auto-") {
            let digest = crate::asks::sha256_hex(format!("{action_id}\u{1f}{fingerprint}").as_bytes());
            action_id = format!("auto-{}", &digest[..32]);
        }
        let mut payload = json!({
            "tool": ARTIFACT_PUBLISH, "path": args.path, "name": args.name, "kind": args.kind, "note": args.note, "file": fingerprint,
            "show": args.show,
        });
        if let Some(audience) = args.audience { payload["audience"] = json!(audience); }
        if let Some(purpose) = args.purpose { payload["purpose"] = json!(purpose); }
        if let Some(agenda) = &args.agenda { payload["agenda"] = json!(agenda); }
        let digest = crate::approvals::request_digest(&payload);
        let store = host.store().map_err(|error| refusal("persistence_unavailable", crate::asks::truncate_chars(&format!("{error:#}"), 300)))?;
        match store.replay(&caller.session, &action_id, &digest) {
            Ok(Ok(Some(mut result))) => {
                if result.get("audience").is_none() {
                    // Old compact receipts lack a metadata snapshot. Use the pinned version's format
                    // and the original request's declarations (legacy defaults for r298).
                    let version = match (result["artifact_id"].as_str(), result["version"].as_u64()) {
                        (Some(id), Some(n)) => store.version(id, super::Which::Version(n))
                            .map_err(|error| refusal("persistence_unavailable", error.to_string()))?,
                        _ => None,
                    };
                    let format = version.map(|(_, v)| super::paths::file_kind(&v.media_type, &v.source_path)).unwrap_or("other");
                    result["audience"] = json!(request.audience.as_deref().unwrap_or("team"));
                    result["purpose"] = json!(request.purpose);
                    result["fileKind"] = json!(format);
                }
                return Ok(result);
            }
            Ok(Err(())) => return Err(refusal("idempotency_conflict", "this action_id was used for a different request; use a new one")),
            Ok(Ok(None)) => {}
            Err(error) => return Err(refusal("persistence_unavailable", crate::asks::truncate_chars(&format!("{error:#}"), 300))),
        }
        use crate::project_agendas::{artifact_refs::PublishAttachment, selection};
        let active = caller.ask_id.as_deref().map(|ask| (ask, caller.session.as_str()));
        let attachment = PublishAttachment::prepare_agent(&request.scope, args.agenda.as_deref(), active, &caller.session);
        let attachment = match attachment {
            Ok(plan) => Ok(plan),
            Err(error) if args.agenda.is_some() => return Err(selection::error(error).to_json()),
            Err(error) => Err(selection::error(error).code),
        };
        let outcome = super::publish::publish(host, &request, now).map_err(|error| match error {
            PublishError::Invalid(detail) => refusal("invalid_arguments", detail),
            PublishError::Forbidden(detail) => refusal("artifact_path_forbidden", detail),
            PublishError::QuotaFull { .. } => refusal(
                "artifact_quota_exceeded",
                "The artifact store is full and the owner was told. Nothing was published: name the file path in your reply instead.",
            ),
            PublishError::Store(error) => refusal("persistence_unavailable", crate::asks::truncate_chars(&format!("{error:#}"), 300)),
        })?;
        let markdown = super::markdown(&outcome.artifact.name, outcome.version.version, &outcome.version.reference);
        let mut detail = if outcome.new_version {
            format!("Published {} version {}. Cite it with the markdown link.", outcome.artifact.name, outcome.version.version)
        } else {
            format!("Unchanged since version {}: nothing new was published. Cite it with the markdown link.", outcome.version.version)
        };
        // After the publish committed: a limited show never fails the publish.
        let shown = args.show && super::show::allow(&caller.session);
        if shown {
            host.emit(super::show::EVENT_SHOW_REQUESTED, super::show::show_event(&outcome, &caller.session, caller.name.as_deref(), now));
            detail.push_str(" The owner's desktop app was asked to show it beside your conversation.");
        } else if args.show {
            detail.push_str(" Not shown: too many show requests in a short time (at most 3 at once, then 1 per 5 s). The owner can still open the link.");
        }
        let mut result = json!({
            "ok": true,
            "artifact_id": outcome.artifact.artifact_id,
            "name": outcome.artifact.name,
            "version": outcome.version.version,
            "ref": outcome.version.reference,
            "link": outcome.version.link,
            "markdown": markdown,
            "new_version": outcome.new_version,
            "audience": outcome.artifact.audience,
            "purpose": outcome.artifact.purpose,
            "fileKind": outcome.artifact.file_kind,
            "scope": outcome.artifact.scope,
            "shown": shown,
            "detail": detail,
        });
        if args.notify_readers.is_none() && outcome.new_version && outcome.version.version > 1 {
            if let Ok(count) = super::version_notices::reader_count(&store, &outcome.artifact, &caller.session, outcome.version.version, now) {
                if count > 0 {
                    result["artifactPublishNotice"] = json!(format!(
                        "{count} agents read an older version; you didn't set notifyReaders. If this change matters to them, call artifact_notify_readers({}); otherwise do nothing.",
                        outcome.version.reference));
                }
            }
        }
        if args.show && !shown {
            result["reason"] = json!("rate_limited");
        }
        if let Some(attachment) = attachment.map(|plan| plan.finish(host, &outcome.artifact, Some(&caller.session)))
            .unwrap_or_else(|code| Some(json!({"state":"skipped","code":code}))) {
            if attachment["state"] == "attached" {
                if let Some(title) = attachment["title"].as_str() {
                    detail.push_str(&format!(" Attached to agenda {title}."));
                }
                if let Some(hint) = attachment["detachHint"].as_str() {
                    detail.push_str(&format!(" {hint}."));
                }
                result["detail"] = json!(detail);
            } else if attachment["state"] == "detached" {
                detail.push_str(" The agenda link was previously detached.");
                result["detail"] = json!(detail);
            }
            result["agendaAttachment"] = attachment;
        }
        if let Err(error) = store.remember(&caller.session, &action_id, &digest, &result, now) {
            eprintln!("artifacts: idempotency record not written: {error:#}");
        }
        Ok(result)
    })();
    let mut value = result.unwrap_or_else(|error| error);
    value["action_id"] = json!(action_id);
    value
}

fn producer_label(producer: &Producer) -> String {
    producer
        .display_name
        .clone()
        .or_else(|| producer.session_id.clone())
        .unwrap_or_else(|| if producer.kind == "auto" { "auto capture".into() } else { producer.kind.clone() })
}

fn list_item(artifact: &ArtifactSummary) -> Value {
    json!({
        "artifact_id": artifact.artifact_id,
        "name": artifact.name,
        "kind": artifact.kind,
        "audience": artifact.audience,
        "purpose": artifact.purpose,
        "fileKind": artifact.file_kind,
        "latest_version": artifact.latest_version,
        "ref": artifact.latest.reference,
        "updated_at": artifact.updated_at,
        "producer": producer_label(&artifact.latest.producer),
        "bytes": artifact.latest.bytes,
        "storage": artifact.latest.storage,
        "archived": artifact.archived_at.is_some(),
        "revision": artifact.revision,
    })
}

fn list(host: &dyn ArtifactHost, caller: &Caller, args: Value) -> Value {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Args {
        #[serde(default)]
        scope: Option<String>,
        #[serde(default)]
        q: Option<String>,
        #[serde(default)]
        kind: Option<String>,
        #[serde(default)]
        limit: Option<u64>,
        #[serde(default)]
        archived: bool,
    }
    let args: Args = match arguments(args) {
        Ok(args) => args,
        Err(error) => return failure("invalid_arguments", error),
    };
    if args.kind.as_deref().is_some_and(|kind| !super::is_kind(kind)) {
        return failure("invalid_arguments", format!("kind: one of {}", super::KINDS.join(", ")));
    }
    let limit = args.limit.map(|limit| limit.clamp(1, LIST_MAX as u64) as usize).unwrap_or(LIST_DEFAULT);
    let store = match host.store() {
        Ok(store) => store,
        Err(error) => return failure("persistence_unavailable", crate::asks::truncate_chars(&format!("{error:#}"), 300)),
    };
    let archived = if args.archived { Archived::Yes } else { Archived::No };
    let base = ListFilter { q: args.q.clone(), kind: args.kind.clone(), archived, limit, ..ListFilter::default() };
    let project_scopes: Vec<_> = caller.readable().into_iter().filter(|scope| scope.kind == "project").collect();
    let scope = args.scope.as_deref().unwrap_or(if project_scopes.is_empty() { "mine" } else { "project" });
    let items = match scope {
        "project" => {
            if project_scopes.is_empty() {
                return json!({"ok": true, "items": [], "detail": "You are not in a project; scope mine lists your own artifacts."})
            }
            store.list(&ListFilter { scopes: Some(project_scopes), ..base }).map(|(items, _)| items)
        },
        "mine" => {
            let own = store.list(&ListFilter { scopes: Some(vec![Scope::session(&caller.session)]), ..base.clone() });
            let produced = if project_scopes.is_empty() { Ok(Vec::new()) } else {
                store.list(&ListFilter { scopes: Some(project_scopes), producer: Some(caller.session.clone()), ..base })
                    .map(|(items, _)| items)
            };
            own.and_then(|(mut own, _)| {
                own.extend(produced?);
                own.sort_by(|left, right| right.updated_at.cmp(&left.updated_at).then(right.artifact_id.cmp(&left.artifact_id)));
                own.truncate(limit);
                Ok(own)
            })
        }
        _ => return failure("invalid_arguments", "scope: project or mine"),
    };
    match items {
        Ok(items) => json!({"ok": true, "items": items.iter().map(list_item).collect::<Vec<_>>()}),
        Err(error) => failure("persistence_unavailable", crate::asks::truncate_chars(&error.to_string(), 300)),
    }
}

fn read(host: &dyn ArtifactHost, caller: &Caller, args: Value, now: DateTime<Utc>) -> Value {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Args {
        #[serde(rename = "ref")]
        reference: String,
        #[serde(default)]
        cursor: Option<u64>,
    }
    let args: Args = match arguments(args) {
        Ok(args) => args,
        Err(error) => return failure("invalid_arguments", error),
    };
    let Some((artifact_id, which)) = super::parse_ref(&args.reference) else {
        return failure("invalid_arguments", "ref: af-<32 hex>@<version> or af-…@latest");
    };
    let store = match host.store() {
        Ok(store) => store,
        Err(error) => return failure("persistence_unavailable", crate::asks::truncate_chars(&format!("{error:#}"), 300)),
    };
    let found = match store.version(&artifact_id, which) {
        Ok(found) => found,
        Err(error) => return failure("persistence_unavailable", crate::asks::truncate_chars(&format!("{error:#}"), 300)),
    };
    let Some((artifact, version)) = found else {
        if let super::Which::Version(number)=which {
            if let Ok(number)=i64::try_from(number) {
                match crate::mention_grants::peer_use::remote_read(&caller.session,&artifact_id,number,args.cursor.unwrap_or(0)){
                    Ok(Some(read))=>return read, Ok(None)=>(),
                    Err(_)=>return failure("peerUnavailable","The remote version is unavailable or its access has changed."),
                }
            }
        }
        return failure("artifact_not_found", "no such artifact you may read (own artifacts and currently readable projects only)");
    };
    let ordinary_access = caller.may_read(&artifact.scope);
    let mut value = if ordinary_access { json!({
        "ok": true,
        "artifact_id": artifact.artifact_id,
        "name": artifact.name,
        "kind": artifact.kind,
        "version": version.version,
        "latest_version": artifact.latest_version,
        "ref": version.reference,
        "markdown": super::markdown(&artifact.name, version.version, &version.reference),
        "media_type": version.media_type,
        "bytes": version.bytes,
        "source_path": version.source_path,
        "note": version.note,
        "producer": producer_label(&version.producer),
        "created_at": version.created_at,
        "cursor": null,
        "next_cursor": null,
        "text": null,
    }) } else {
        let permitted = matches!(which, super::Which::Version(_)) && version.storage == "blob"
            && i64::try_from(version.version).ok().is_some_and(|number|
                crate::mention_grants::local_root_readable(&caller.session,&artifact_id,number).unwrap_or(false));
        if !permitted {
            if matches!(which,super::Which::Version(_)) && version.storage=="blob" {
                if let Ok(number)=i64::try_from(version.version) {
                    let local=crate::peers::pair::host();
                    if let Ok(Some(page))=crate::mention_grants::peer_child::usage::read(&caller.session,Some(&local),
                        &artifact_id,number,args.cursor.unwrap_or(0)){return page;}
                }
            }
            return failure("artifact_not_found", "no such artifact you may read (own artifacts and currently readable projects only)");
        }
        json!({"ok":true,"artifact_id":artifact_id,"name":artifact.name,"version":version.version,
            "media_type":version.media_type,"bytes":version.bytes,"cursor":null,"next_cursor":null,"text":null})
    };
    if ordinary_access {
        if let Some(notice) = super::version_notices::read_notice(&artifact.artifact_id, version.version, artifact.latest_version) {
            value["versionNotice"] = json!(notice);
        }
    }
    let finish = |value: Value| {
        if value["ok"] == true {
            super::version_notices::record_read(&store, &artifact.artifact_id, version.version, &caller.session, now);
        }
        value
    };
    let located = super::read::locate(&store, &version, &artifact.scope);
    let Some(path) = located.path else {
        value["detail"] = json!(if located.external_changed == Some(true) {
            "The content is not stored in cutex (a large file registered by path) and the file changed or is gone since this version."
        } else {
            "The content of this version is unavailable."
        });
        return finish(value);
    };
    if !super::paths::is_text_media(&version.media_type) {
        value["binary"] = json!(true);
        value["detail"] = json!("Binary artifact: metadata only. The owner can open it in the desktop.");
        return finish(value);
    }
    let cursor = args.cursor.unwrap_or(0);
    let (bytes, total) = match super::read::window_for_version(&path, cursor, PAGE_BYTES, &version, &artifact.scope) {
        Ok(window) => window,
        Err(error) => return failure("persistence_unavailable", crate::asks::truncate_chars(&error.to_string(), 300)),
    };
    let more = cursor + (bytes.len() as u64) < total;
    let Some(text) = super::read::text_of(&bytes, more) else {
        value["binary"] = json!(true);
        value["detail"] = json!("Not UTF-8 text: metadata only.");
        return finish(value);
    };
    let end = cursor + text.len() as u64;
    value["cursor"] = json!(cursor.min(total));
    value["next_cursor"] = if end < total { json!(end) } else { Value::Null };
    value["text"] = json!(text);
    finish(value)
}

fn archive(host: &dyn ArtifactHost, caller: &Caller, args: Value, action_id: &str, now: DateTime<Utc>) -> Value {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "camelCase")]
    struct Args {
        artifact_id: Option<String>,
        artifact_ids: Option<Vec<String>>,
        archived: bool,
        expected_revision: Option<u64>,
    }
    let args: Args = match arguments(args) {
        Ok(args) => args,
        Err(error) => return failure("invalid_arguments", error),
    };
    let (references, single) = match (args.artifact_id, args.artifact_ids) {
        (Some(reference), None) => (vec![reference], true),
        (None, Some(references)) if (1..=ARCHIVE_BATCH_MAX).contains(&references.len()) => (references, false),
        _ => return failure("invalid_arguments", "Provide artifactId or 1–100 entries in artifactIds."),
    };
    if args.expected_revision == Some(0) {
        return failure("invalid_arguments", "expectedRevision must be positive.");
    }
    let run = || -> anyhow::Result<Value> {
        let authority = ArchiveAuthority::prepare(&caller.session)?;
        let digest = crate::approvals::request_digest(&json!({"tool":ARTIFACT_ARCHIVE,"refs":references,
            "single":single,"archived":args.archived,"expectedRevision":args.expected_revision,"project":authority.project()}));
        let (mut result, events) = host.store()?.archive(&authority, ArchiveBatch {
            references: &references,
            archived: args.archived,
            expected_revision: args.expected_revision,
            action_id,
            digest: &digest,
        }, now)?;
        for params in events {
            host.emit(super::EVENT_UPDATED, params);
        }
        if single && result["ok"] == true {
            result = result["results"][0].take();
        }
        Ok(result)
    };
    let mut result = run().unwrap_or_else(|error| failure("persistence_unavailable", crate::asks::truncate_chars(&format!("{error:#}"), 300)));
    result["action_id"] = json!(action_id);
    result
}

fn directs(caller: &Caller, scope: &Scope) -> bool {
    scope.kind == "project" && crate::asks::directory::Directory::director_snapshot_shared().ok().is_some_and(|snapshot| {
        crate::asks::directory::Directory::director_projects(&snapshot, &caller.session).contains(&scope.id)
    })
}

fn notify_readers(host: &dyn ArtifactHost, caller: &Caller, args: Value, now: DateTime<Utc>) -> Value {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Args {
        #[serde(rename = "ref")]
        reference: String,
        note: Option<String>,
        #[serde(default, rename = "statusOnly")]
        status_only: bool,
    }
    let args: Args = match arguments(args) {
        Ok(args) => args,
        Err(error) => return failure("invalid_arguments", error),
    };
    let Some((id, super::Which::Version(version))) = super::parse_ref(&args.reference) else {
        return failure("invalid_arguments", "ref: use a pinned artifact version");
    };
    let update = || -> anyhow::Result<Value> {
        let store = host.store()?;
        let hidden = || failure("artifact_not_found", "no such artifact you may manage");
        let Some((artifact, published)) = store.version(&id, super::Which::Version(version))? else {
            return Ok(hidden());
        };
        let producer = caller.may_read(&artifact.scope) && published.producer.kind == "agent"
            && published.producer.session_id.as_deref() == Some(&caller.session);
        if !producer && !directs(caller, &artifact.scope) {
            return Ok(hidden());
        }
        if args.status_only {
            Ok(if args.note.is_some() { failure("invalid_arguments", "omit note when requesting notification status") }
                else { super::version_notices::notification_status(&store, &id, version)? })
        } else {
            super::version_notices::request_notification(&store, &id, version, args.note.as_deref(), now)
        }
    };
    update().unwrap_or_else(|error| failure("persistence_unavailable", crate::asks::truncate_chars(&error.to_string(), 300)))
}

fn readers(host: &dyn ArtifactHost, caller: &Caller, args: Value, now: DateTime<Utc>) -> Value {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "camelCase")]
    struct Args { artifact_id: String, cursor: Option<i64> }
    let args: Args = match arguments(args) {
        Ok(args) => args,
        Err(error) => return failure("invalid_arguments", error),
    };
    let load = || -> anyhow::Result<Value> {
        let store = host.store()?;
        let Some(artifact) = store.get(&args.artifact_id)?.filter(|artifact| directs(caller, &artifact.scope)) else {
            return Ok(failure("artifact_not_found", "no such artifact you direct"));
        };
        super::version_notices::reader_page(&store, &artifact, args.cursor, 50, now, true)
    };
    load().unwrap_or_else(|error| failure("persistence_unavailable", crate::asks::truncate_chars(&error.to_string(), 300)))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::super::host::tests::TestHost;
    use super::*;

    pub fn caller(session: &str, project: Option<&str>) -> Caller {
        Caller {
            session: session.into(),
            name: Some("Eva".into()),
            profile: Some("Zephyr".into()),
            model: Some("glm-5".into()),
            runtime_generation: Some(3),
            project: project.map(str::to_string),
            turn_id: Some("turn-1".into()),
            ask_id: Some("ask-1".into()),
        }
    }

    #[test]
    fn artifact_archive_respects_current_project_and_original_publisher() {
        use crate::agent_management::{AgentManagementStore, ManagedAgentRecord, ProjectAuthority, ProjectId};
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let host = TestHost::new("archive");
        let workspace = host.workspace("work");
        let director = caller("cutex.archive-director", Some("archive-a"));
        let other_director = caller("cutex.archive-outsider", Some("archive-b"));
        let publisher = caller("cutex.archive-publisher", Some("archive-a"));
        let member = caller("cutex.archive-member", Some("archive-a"));
        let personal = caller("cutex.archive-personal", None);
        let now = Utc::now();
        let roster = AgentManagementStore::open_default().unwrap();
        roster.with_state(true, |mut snapshot| {
            for agent in [&director, &other_director] {
                let project = ProjectId::new(agent.project.clone().unwrap()).unwrap();
                let authority: ProjectAuthority = serde_json::from_value(json!({"project_id":project,
                    "authorized_director_session":agent.session,"authority_epoch":1,"updated_at":"2026-12-23T00:00:00Z"})).unwrap();
                snapshot.projects.insert(project, authority);
            }
            for agent in [&publisher, &member] {
                let managed: ManagedAgentRecord = serde_json::from_value(json!({"project_id":"archive-a",
                    "created_by_director_session":director.session,"cutex_session_id":agent.session,
                    "native_session_id":format!("native-{}",agent.session),"created_at":"2026-12-23T00:00:00Z",
                    "spec":{"name":agent.session,"cwd":workspace,"profile":"fixture","runtime_backend":"cute-alden",
                    "model":"model","reasoning":"medium","permissions":"workspace-write",
                    "approval_policy":"never","sandbox_mode":"workspace-write","groups":[]}})).unwrap();
                snapshot.agents.insert(managed.cutex_session_id.clone(), managed);
            }
            Ok((snapshot, (), true))
        }).unwrap();
        let store = host.store().unwrap();
        let blob = |scope: &Scope, name, producer| {
            store.publish(super::super::store::tests::blob(scope, name, "content", producer), 1024, now).unwrap().artifact
        };
        let owned = blob(&publisher.scope(), "shared", publisher.producer());
        let owner_artifact = blob(&publisher.scope(), "owner", Producer::owner());
        let outside = blob(&other_director.scope(), "foreign", other_director.producer());
        let personal_artifact = blob(&personal.scope(), "personal", personal.producer());
        let version = super::super::store::NewVersion {
            content: super::super::store::Content::External { sha256: None, bytes: 4096, source_stamp: None },
            ..super::super::store::tests::blob(&publisher.scope(), "shared", "different", member.producer())
        };
        let latest = store.publish(version, 1024, now).unwrap();
        assert_eq!(latest.version.version, 2);
        let archived_revision = latest.artifact.revision + 1;
        let usage = store.usage().unwrap();
        let run = |agent: &Caller, args, action| handle(&host, agent, ARTIFACT_ARCHIVE, args, action, now);
        let request = json!({"artifactId":owned.artifact_id,"archived":true});
        assert_eq!(run(&member, request.clone(), "forbidden")["code"], "artifact_not_found");
        assert_eq!(run(&other_director, request.clone(), "cross-project")["code"], "artifact_not_found");
        assert_eq!(run(&personal, json!({"artifactId":personal_artifact.artifact_id,"archived":true}), "personal")["code"],
            "artifact_not_found");
        // Publish can read its action before archive and finish writing its
        // receipt after archive commits. Both tools retain their own result.
        let publish_result = json!({"ok":true,"artifact_id":owned.artifact_id});
        assert_eq!(store.replay(&publisher.session, "own", "publish-digest").unwrap(), Ok(None));
        let archived = run(&publisher, json!({"artifactId":owned.latest.link,"archived":true}), "own");
        assert_eq!(archived["ok"], true, "{archived}");
        assert_eq!(archived["revision"], archived_revision);
        store.remember(&publisher.session, "own", "publish-digest", &publish_result, now).unwrap();
        assert_eq!(run(&publisher, json!({"artifactId":owned.latest.link,"archived":true}), "own"), archived);
        assert_eq!(store.replay(&publisher.session, "own", "publish-digest").unwrap(), Ok(Some(publish_result)));
        assert_eq!(run(&publisher, json!({"artifactId":owned.latest.link,"archived":false}), "own")["code"], "idempotency_conflict");

        let list = |args| handle(&host, &director, ARTIFACT_LIST, args, "list", now);
        assert_eq!(list(json!({}))["items"].as_array().unwrap().len(), 1);
        let result = list(json!({"archived":true}));
        let item = &result["items"][0];
        assert_eq!(item["artifact_id"], owned.artifact_id);
        assert_eq!(item["bytes"], 4096);
        assert_eq!(item["storage"], "external");
        assert_eq!(item["archived"], true);
        assert_eq!(item["revision"], archived_revision);
        assert_eq!(list(json!({"archived":false}))["items"][0]["storage"], "blob");
        let read = handle(&host, &director, ARTIFACT_READ, json!({"ref":owned.latest.reference}), "read", now);
        assert_eq!(read["text"], "content");
        assert_eq!(store.usage().unwrap(), usage);

        let batch = json!({"artifactIds":[owner_artifact.artifact_id, outside.artifact_id, owned.artifact_id, "invalid"],
            "archived":true,"expectedRevision":1});
        let results = run(&director, batch.clone(), "batch");
        assert_eq!(results["results"][0]["changed"], true, "{results}");
        assert_eq!(results["results"][1]["code"], "artifact_not_found");
        assert_eq!(results["results"][2]["code"], "artifact_revision_conflict");
        assert_eq!(results["results"][2]["revision"], archived_revision);
        assert_eq!(results["results"][3]["code"], "invalid_arguments");
        assert_eq!(run(&director, batch, "batch"), results);
        let restore = |action| run(&director, json!({"artifactId":owned.artifact_id,"archived":false}), action);
        assert_eq!(restore("restore")["changed"], true);
        assert_eq!(restore("noop")["changed"], false);
        assert_eq!(restore("restore")["revision"], archived_revision + 1);
        assert_eq!(host.methods().iter().filter(|method| method.as_str() == super::super::EVENT_UPDATED).count(), 3);
        assert_eq!(store.usage().unwrap(), usage);
        assert_eq!(run(&director, json!({"artifactIds":vec![&owned.artifact_id;101],"archived":true}), "too-many")["code"],
            "invalid_arguments");
        assert_eq!(run(&director, json!({"artifactId":owned.artifact_id,"artifactIds":[owned.artifact_id],
            "archived":true}), "both")["code"], "invalid_arguments");
    }

    #[test]
    fn historical_read_and_explicit_notice_keep_the_requested_version() {
        let host = TestHost::new("version-notice");
        let workspace = host.workspace("work");
        let producer = caller("cutex.producer", Some("project-a"));
        let reader = caller("cutex.reader", Some("project-a"));
        let outsider = caller("cutex.outside", Some("project-b"));
        host.set_session(&producer.session, &workspace);
        let path = workspace.join("plan.md");
        let now = Utc::now();
        let publish = |body: &str, action: &str, notify: Option<bool>| {
            std::fs::write(&path, body).unwrap();
            let mut args = json!({"path":"plan.md","kind":"plan"});
            if let Some(notify) = notify { args["notifyReaders"] = json!(notify); }
            handle(&host, &producer, ARTIFACT_PUBLISH, args, action, now)
        };
        let first = publish("old", "pub1", None);
        assert_eq!(first["ok"], true, "{first}");
        let second = publish("new", "pub2", None);
        assert_eq!(second["ok"], true, "{second}");
        assert!(second.get("artifactPublishNotice").is_none());
        let id = first["artifact_id"].as_str().unwrap();
        let v1 = super::super::version_ref(id, 1);
        let v2 = super::super::version_ref(id, 2);
        let read = |caller: &Caller, reference: &str| handle(&host, caller, ARTIFACT_READ, json!({"ref":reference}), "read", now);
        assert_eq!(read(&outsider, &v1)["ok"], false);
        let older = read(&reader, &v1);
        assert_eq!(older["text"], "old");
        assert_eq!(older["versionNotice"], format!("Note: this is v1; latest is v2 ({id}@latest)."));
        assert!(read(&reader, &v2).get("versionNotice").is_none());
        let store = host.store().unwrap();
        let entries = super::super::version_notices::readers(&store, id, None, 2, now).unwrap();
        assert_eq!(entries.iter().map(|entry| entry.version).collect::<Vec<_>>(), [2,1]);
        assert!(entries.iter().all(|entry| entry.reader_session_id == reader.session));
        let notify = |caller: &Caller, note: &str| handle(&host, caller, ARTIFACT_NOTIFY_READERS, json!({"ref":v2,"note":note}), "notify", now);
        assert_eq!(notify(&outsider, "private")["ok"], false);
        assert_eq!(notify(&reader, "not the producer")["ok"], false);
        assert_eq!(notify(&producer, "change")["enqueued"], true);
        let addendum = notify(&producer, "updated explanation");
        assert_eq!(addendum["enqueued"], false);
        assert_eq!(addendum["reason"], "noteMerged");
        assert_eq!(notify(&producer, "updated explanation")["reason"], "alreadyQueued");
        let third = publish("third", "pub3", Some(true));
        let explicit = handle(&host, &producer, ARTIFACT_NOTIFY_READERS, json!({"ref":third["ref"]}), "notify3", now);
        assert_eq!(explicit["enqueued"], false);
        assert_eq!(explicit["pending"], true);
        assert_eq!(explicit["reason"], "alreadyQueued");
    }

    #[test]
    fn definitions_are_closed_and_runtime_worded() {
        for runtime in [ToolRuntime::Codex, ToolRuntime::Claude] {
            let tools = definitions(runtime);
            assert_eq!(tools.len(), TOOLS.len());
            for tool in &tools {
                assert_eq!(tool["inputSchema"]["additionalProperties"], false);
                let properties = tool["inputSchema"]["properties"].as_object().unwrap();
                for key in properties.keys() {
                    assert!(!["caller", "token", "threadId", "thread_id", "session"].contains(&key.as_str()));
                }
            }
        }
        assert!(definitions(ToolRuntime::Claude)[2]["description"].as_str().unwrap().contains("Read tool"));
        assert!(definitions(ToolRuntime::Codex)[0]["description"].as_str().unwrap().contains("final message"));
    }

    #[test]
    fn registered_managed_project_workspace_allows_only_its_own_deliverables() {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        std::fs::write(home.root().join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
        let cutex = super::super::paths::canonical(&crate::config::paths::config_dir().unwrap())
            .unwrap_or_else(|| crate::config::paths::config_dir().unwrap());
        let managed = cutex.join("project-workspaces");
        let workspace = managed.join("team-files");
        let foreign = managed.join("other-team");
        let reports = workspace.join("reports");
        let sessions = cutex.join("runtime").join("sessions");
        let tokens = cutex.join("runtime").join("management-clients");
        for dir in [&reports, &foreign, &sessions, &tokens] {
            std::fs::create_dir_all(dir).unwrap();
        }
        std::fs::write(cutex.join("config.json"), "{}").unwrap();
        std::fs::write(sessions.join("conversation.jsonl"), "protected fixture").unwrap();
        std::fs::write(tokens.join("tokens.json"), "protected fixture").unwrap();
        std::fs::write(foreign.join("other.md"), "other project").unwrap();
        std::fs::write(reports.join("result.md"), "# Result").unwrap();
        std::fs::write(workspace.join(".env"), "credential fixture").unwrap();
        std::fs::hard_link(cutex.join("config.json"), workspace.join("hardlink.md")).unwrap();

        let host = TestHost::new("managed-project");
        let outside = host.workspace("outside");
        std::fs::write(outside.join("outside.md"), "external file").unwrap();
        assert!(super::super::paths::tests::make_dir_link(&outside, &workspace.join("external-link")));
        let canonical_sessions = super::super::paths::canonical(&sessions).unwrap();
        assert!(super::super::paths::tests::make_dir_link(&canonical_sessions, &workspace.join("session-link")));
        assert!(super::super::paths::tests::make_dir_link(&foreign, &managed.join("alias")));
        host.set_project_root("mine", &workspace);
        host.set_project_root("theirs", &foreign);
        host.projects.borrow_mut().insert("cutex.a".into(), "mine".into());
        host.set_session("cutex.a", &workspace);
        host.paths.borrow_mut().get_mut("cutex.a").unwrap().writable_roots =
            vec![cutex.clone(), foreign.clone(), outside.clone()];
        let agent = caller("cutex.a", Some("mine"));
        let publish = |path: &str, id: &str| handle(
            &host, &agent, ARTIFACT_PUBLISH, json!({"path":path}), id, Utc::now(),
        );
        let published = publish("reports/result.md", "good");
        assert_eq!(published["ok"], true, "{published}");
        assert_eq!(published["scope"], json!({"kind":"project","id":"mine"}));
        #[cfg(windows)]
        assert_eq!(publish(r"REPORTS\result.md", "windows")["ok"], true);

        for (path, id) in [
            (cutex.join("config.json"), "config"),
            (tokens.join("tokens.json"), "tokens"),
            (sessions.join("conversation.jsonl"), "sessions"),
            (foreign.join("other.md"), "foreign"),
            (workspace.join(".env"), "credential"),
            (workspace.join("hardlink.md"), "hardlink"),
        ] {
            let result = publish(path.to_str().unwrap(), id);
            assert_eq!(result["code"], "artifact_path_forbidden", "{result}");
        }
        for path in [
            "../other-team/other.md",
            "../team-files/reports/result.md",
            "external-link/outside.md",
            "session-link/conversation.jsonl",
        ] {
            let result = publish(path, "escape");
            assert_eq!(result["code"], "artifact_path_forbidden", "{path}: {result}");
        }
        host.set_project_root("mine", &managed.join("alias"));
        let result = publish(foreign.join("other.md").to_str().unwrap(), "aliased-root");
        assert_eq!(result["code"], "artifact_path_forbidden", "{result}");
        host.set_project_root("mine", &workspace);
        host.projects.borrow_mut().insert("cutex.a".into(), "theirs".into());
        let result = publish("reports/result.md", "stale-membership");
        assert_eq!(result["code"], "artifact_path_forbidden", "{result}");
    }

    #[test]
    fn registered_managed_scratch_workspace_belongs_to_its_session() {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        std::fs::write(home.root().join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
        let cutex = crate::config::paths::config_dir().unwrap();
        let scratch = cutex.join("agents-scratch");
        let mine = scratch.join("20261206-01234567");
        let theirs = scratch.join("20261206-89abcdef");
        let mut roster = crate::session::model::CutexSessionStore::default();
        for (sid, cwd) in [("cutex.a", &mine), ("cutex.b", &theirs)] {
            std::fs::create_dir_all(cwd).unwrap();
            std::fs::write(cwd.join("result.md"), "ordinary deliverable").unwrap();
            roster.sessions.insert(sid.into(), serde_json::from_value(json!({
                "cutex_session_id":sid,"host_id":"fixture","cwd":cwd,
                "created_at":Utc::now(),"updated_at":Utc::now(),
                "sandbox_mode":"workspace-write","approval_policy":"on-request"
            })).unwrap());
        }
        crate::session::store::save_cutex_session_store(&roster).unwrap();
        let host = TestHost::new("managed-scratch");
        host.set_session("cutex.a", &mine);
        let agent = caller("cutex.a", None);
        let publish = |path: &str, action: &str| handle(
            &host, &agent, ARTIFACT_PUBLISH, json!({"path":path}), action, Utc::now(),
        );
        let result = publish("result.md", "mine");
        assert_eq!(result["ok"], true, "{result}");
        host.set_session("cutex.a", &theirs);
        let result = publish("result.md", "theirs");
        assert_eq!(result["code"], "artifact_path_forbidden", "{result}");
    }

    #[test]
    fn registered_external_project_requires_the_same_publish_and_read_guards() {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        std::fs::write(home.root().join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
        let cutex = crate::config::paths::config_dir().unwrap();
        std::fs::create_dir_all(&cutex).unwrap();
        let protected = cutex.join("fixture-token");
        std::fs::write(&protected, "private fixture").unwrap();

        let host = TestHost::new("external-project");
        host.settings.borrow_mut().max_blob_bytes = 4;
        let workspace = host.workspace("project");
        let outside = host.workspace("outside");
        let reports = workspace.join("reports");
        std::fs::create_dir(&reports).unwrap();
        std::fs::write(reports.join("result.md"), "project deliverable").unwrap();
        std::fs::write(outside.join("result.md"), "outside file").unwrap();
        std::fs::hard_link(protected, workspace.join("renamed.md")).unwrap();
        assert!(super::super::paths::tests::make_dir_link(&outside, &workspace.join("link")));

        let project = crate::agent_management::ProjectId::new("external").unwrap();
        crate::agent_management::AgentManagementStore::open_default().unwrap()
            .with_state(true, |mut snapshot| {
                snapshot.project_states.insert(project.clone(), serde_json::from_value(json!({
                    "project_id":project.as_str(),"lifecycle":"active","revision":1,
                    "created_at":"2026-12-06T00:00:00Z","updated_at":"2026-12-06T00:00:00Z",
                    "workspace_root":workspace,
                })).unwrap());
                Ok((snapshot, (), true))
            }).unwrap();
        host.set_project_root(project.as_str(), &workspace);
        host.projects.borrow_mut().insert("cutex.a".into(), project.as_str().into());
        host.set_session("cutex.a", &workspace);
        host.paths.borrow_mut().get_mut("cutex.a").unwrap().writable_roots.push(outside.clone());
        let agent = caller("cutex.a", Some(project.as_str()));
        let publish = |path: &str, action: &str| handle(
            &host, &agent, ARTIFACT_PUBLISH, json!({"path":path}), action, Utc::now(),
        );
        let published = publish("reports/result.md", "good");
        assert_eq!(published["ok"], true, "{published}");
        for path in ["renamed.md", "link/result.md", "../outside/result.md"] {
            let result = publish(path, path);
            assert_eq!(result["code"], "artifact_path_forbidden", "{path}: {result}");
        }

        use super::super::{read, Which};
        let store = host.store().unwrap();
        let (artifact, version) = store.version(published["artifact_id"].as_str().unwrap(), Which::Latest)
            .unwrap().unwrap();
        assert_eq!(version.storage, "external");
        let located = read::locate(&store, &version, &artifact.scope).path.unwrap();
        let read = || read::window_for_version(&located, 0, 100, &version, &artifact.scope);
        assert_eq!(read().unwrap().0, b"project deliverable");
        std::fs::rename(&reports, workspace.join("kept")).unwrap();
        assert!(super::super::paths::tests::make_dir_link(&outside, &reports));
        assert!(read().is_err());
        assert!(read::locate(&store, &version, &artifact.scope).path.is_none());
        std::fs::rename(&workspace, host.dir.join("original-project")).unwrap();
        assert!(super::super::paths::tests::make_dir_link(&outside, &workspace));
        let result = publish("result.md", "replaced-root");
        assert_eq!(result["code"], "artifact_path_forbidden", "{result}");
    }

    #[test]
    fn publish_list_read_with_provenance_and_scopes() {
        let host = TestHost::new("tools");
        let workspace = host.workspace("ws");
        let elsewhere = host.workspace("cwd-b");
        std::fs::create_dir_all(workspace.join("reports")).unwrap();
        std::fs::write(workspace.join("reports/r.md"), "line one\nline two\n").unwrap();
        std::fs::write(workspace.join("fig.png"), [0x89, b'P', b'N', b'G', 0]).unwrap();
        host.set_session("cutex.a", &workspace.join("reports"));
        host.set_session("cutex.b", &elsewhere);
        host.set_project_root("proj-a", &workspace);
        host.projects.borrow_mut().insert("cutex.a".into(), "proj-a".into());
        let a = caller("cutex.a", Some("proj-a"));
        let now = Utc::now();
        let published = handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": "r.md", "note": "first"}), "auto-1", now);
        assert_eq!(published["ok"], true, "{published}");
        assert_eq!(published["version"], 1);
        assert_eq!(published["new_version"], true);
        assert_eq!(published["scope"], json!({"kind": "project", "id": "proj-a"}));
        let reference = published["ref"].as_str().unwrap().to_string();
        assert_eq!(published["markdown"], format!("[r.md v1](cutex:artifact/{reference})"));
        assert_eq!(published["link"], format!("cutex:artifact/{reference}"));
        assert!(published["action_id"].as_str().unwrap().starts_with("auto-"));
        assert_ne!(published["action_id"], "auto-1", "the derived id follows the file");
        let (event_method, event) = host.events.borrow()[0].clone();
        assert_eq!(event_method, super::super::EVENT_PUBLISHED);
        assert_eq!(event["producer"]["turnId"], "turn-1");
        assert_eq!(event["producer"]["askId"], "ask-1");
        assert_eq!(event["producer"]["runtimeGeneration"], 3);
        assert_eq!(event["producer"]["profile"], "Zephyr");
        assert_eq!(event["name"], "reports/r.md", "named relative to the project workspace");
        assert_eq!(published["audience"], "team");
        assert_eq!(published["fileKind"], "document");
        let db = host.store().unwrap().dir().join("artifacts-v1.sqlite3");
        rusqlite::Connection::open(db).unwrap().execute(
            "UPDATE actions SET result=json_remove(result,'$.audience','$.purpose','$.fileKind') WHERE caller=?1",
            [&a.session],
        ).unwrap();
        // The same call replays; a model action id reused for another request conflicts.
        let replay = handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": "r.md", "note": "first"}), "auto-1", now);
        assert_eq!(replay, published, "legacy compact receipt projects the same fields as a fresh result");
        assert_eq!(host.events.borrow().len(), 1, "a replay publishes nothing");
        handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": "r.md"}), "mine-1", now);
        let conflict = handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": "r.md", "note": "x"}), "mine-1", now);
        assert_eq!(conflict["code"], "idempotency_conflict");
        let conflict = handle(&host, &a, ARTIFACT_PUBLISH, json!({"path":"r.md","audience":"owner"}), "mine-1", now);
        assert_eq!(conflict["code"], "idempotency_conflict");
        for bad in [json!({"path":"r.md","audience":"public"}), json!({"path":"r.md","purpose":"custom"})] {
            assert_eq!(handle(&host, &a, ARTIFACT_PUBLISH, bad, "invalid", now)["code"], "invalid_arguments");
        }
        // Editing the file: the same derived call is a new action and version.
        std::fs::write(workspace.join("reports/r.md"), "line one\nline 2\n").unwrap();
        let filetime = std::time::SystemTime::now() + std::time::Duration::from_secs(5);
        std::fs::File::options().write(true).open(workspace.join("reports/r.md")).unwrap().set_modified(filetime).unwrap();
        let second = handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": "r.md", "note": "first"}), "auto-1", now);
        assert_eq!((second["version"].as_u64(), second["new_version"].as_bool()), (Some(2), Some(true)), "{second}");
        // Refusals.
        let outside = handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": elsewhere.join("x.md").display().to_string()}), "auto-2", now);
        assert_eq!(outside["code"], "invalid_arguments", "missing file");
        std::fs::write(elsewhere.join("x.md"), "x").unwrap();
        let outside = handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": elsewhere.join("x.md").display().to_string()}), "auto-3", now);
        assert_eq!(outside["code"], "artifact_path_forbidden");
        assert_eq!(outside["status"], "no_write");
        assert_eq!(handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": "r.md", "caller": "x"}), "auto-4", now)["code"], "invalid_arguments");
        // Binary publish, list and read.
        let figure = handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": "../fig.png"}), "auto-5", now);
        assert_eq!(figure["ok"], true, "{figure}");
        let listed = handle(&host, &a, ARTIFACT_LIST, json!({}), "", now);
        assert_eq!(listed["items"].as_array().unwrap().len(), 2, "{listed}");
        assert_eq!(listed["items"][0]["producer"], "Eva");
        let figures = handle(&host, &a, ARTIFACT_LIST, json!({"kind": "figure"}), "", now);
        assert_eq!(figures["items"].as_array().unwrap().len(), 1);
        let read_v1 = handle(&host, &a, ARTIFACT_READ, json!({"ref": reference}), "", now);
        assert_eq!(read_v1["text"], "line one\nline two\n", "{read_v1}");
        assert_eq!(read_v1["next_cursor"], Value::Null);
        let latest = handle(&host, &a, ARTIFACT_READ, json!({"ref": format!("cutex:artifact/{}@latest", published["artifact_id"].as_str().unwrap())}), "", now);
        assert_eq!(latest["text"], "line one\nline 2\n");
        let paged = handle(&host, &a, ARTIFACT_READ, json!({"ref": reference, "cursor": 9}), "", now);
        assert_eq!(paged["text"], "line two\n");
        let binary = handle(&host, &a, ARTIFACT_READ, json!({"ref": figure["ref"]}), "", now);
        assert_eq!((binary["binary"].as_bool(), binary["text"].is_null()), (Some(true), true));
        // Another project's agent cannot list or read them.
        let b = caller("cutex.b", None);
        assert_eq!(handle(&host, &b, ARTIFACT_READ, json!({"ref": reference}), "", now)["code"], "artifact_not_found");
        assert_eq!(handle(&host, &b, ARTIFACT_LIST, json!({}), "", now)["items"], json!([]));
        assert_eq!(handle(&host, &b, ARTIFACT_LIST, json!({"scope": "project"}), "", now)["items"], json!([]));
        // b publishes into its own session scope; "mine" lists it.
        std::fs::write(elsewhere.join("notes.md"), "n").unwrap();
        let own = handle(&host, &b, ARTIFACT_PUBLISH, json!({"path": "notes.md"}), "auto-6", now);
        assert_eq!(own["scope"], json!({"kind": "session", "id": "cutex.b"}));
        assert_eq!(handle(&host, &b, ARTIFACT_LIST, json!({"scope": "mine"}), "", now)["items"][0]["name"], "notes.md");
        // a's "mine": the project artifacts it produced.
        assert_eq!(handle(&host, &a, ARTIFACT_LIST, json!({"scope": "mine"}), "", now)["items"].as_array().unwrap().len(), 2);
        assert_eq!(handle(&host, &a, ARTIFACT_READ, json!({"ref": "nope"}), "", now)["code"], "invalid_arguments");
    }

    #[test]
    fn show_requests_the_side_view_after_publishing_and_is_rate_limited() {
        let host = TestHost::new("show");
        let workspace = host.workspace("ws");
        std::fs::write(workspace.join("doodle.html"), "<svg></svg>").unwrap();
        // A session id of its own: the limiter is process-wide.
        let session = format!("cutex.show-{}", uuid::Uuid::new_v4().simple());
        host.set_session(&session, &workspace);
        let a = caller(&session, None);
        let now = Utc::now();
        let plain = handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": "doodle.html"}), "plain", now);
        assert_eq!((plain["ok"].as_bool(), plain["shown"].as_bool()), (Some(true), Some(false)), "{plain}");
        assert!(plain.get("reason").is_none());
        assert_eq!(host.methods(), [super::super::EVENT_PUBLISHED]);
        // Unchanged content: no new version, but it is shown again.
        let shown = handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": "doodle.html", "show": true}), "show-1", now);
        assert_eq!((shown["shown"].as_bool(), shown["new_version"].as_bool()), (Some(true), Some(false)), "{shown}");
        let events = host.events.borrow().clone();
        let (method, event) = events.last().unwrap();
        assert_eq!(method, super::super::show::EVENT_SHOW_REQUESTED);
        assert_eq!(event["artifactId"], plain["artifact_id"]);
        assert_eq!(event["ref"], shown["ref"]);
        assert_eq!(event["cutexSessionId"], session.as_str());
        assert_eq!(event["displayName"], "Eva");
        assert_eq!(event["mediaType"], "text/html");
        assert_eq!(event["newVersion"], false);
        // A replay of the same action shows nothing new; the same action id with another show conflicts.
        let count = host.events.borrow().len();
        assert_eq!(handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": "doodle.html", "show": true}), "show-1", now)["shown"], true);
        assert_eq!(host.events.borrow().len(), count);
        assert_eq!(handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": "doodle.html"}), "show-1", now)["code"], "idempotency_conflict");
        // Burst of 3, then the publish still succeeds without a show.
        for n in 2..=3 {
            assert_eq!(handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": "doodle.html", "show": true}), &format!("show-{n}"), now)["shown"], true);
        }
        let limited = handle(&host, &a, ARTIFACT_PUBLISH, json!({"path": "doodle.html", "show": true}), "show-4", now);
        assert_eq!((limited["ok"].as_bool(), limited["shown"].as_bool(), limited["reason"].as_str()), (Some(true), Some(false), Some("rate_limited")), "{limited}");
        let shows = host.methods().iter().filter(|m| m.as_str() == super::super::show::EVENT_SHOW_REQUESTED).count();
        assert_eq!(shows, 3);
        // A failed publish never shows.
        let missing = handle(&host, &caller(&format!("{session}-b"), None), ARTIFACT_PUBLISH, json!({"path": "nope.html", "show": true}), "x", now);
        assert_eq!(missing["ok"], false);
        assert!(missing.get("shown").is_none());
    }

    /// End to end through the Agent Bus delegation route (`/api/asks/v1`
    /// body as the MCP facade sends it): identity from the fence, provenance
    /// from the directory, the admission lease and the call's turn.
    #[test]
    fn the_delegation_route_serves_artifact_tools() {
        use crate::asks::store::tests::{temp_store, REQUESTER};
        let (mut world, world_dir) = crate::asks::scheduler::tests::world("artifacts");
        let host = std::rc::Rc::new(TestHost::new("route"));
        let workspace = host.workspace("alpha");
        std::fs::write(workspace.join("plan.md"), "# Plan\n").unwrap();
        host.set_session(REQUESTER, &workspace);
        host.set_project_root("alpha", &workspace);
        world.artifacts = Some(host.clone());
        let (store, store_dir) = temp_store("artifact-route");
        let now = Utc::now();
        store
            .with_state(|state| {
                state.leases.insert(
                    REQUESTER.into(),
                    crate::asks::model::AdmissionLease {
                        cutex_session_id: REQUESTER.into(),
                        holder: crate::asks::model::LeaseHolder::Ask { ask_id: "ask-77".into(), attempt: 1 },
                        native_message_id: "m-1".into(),
                        runtime_generation: 1,
                        turn_id: Some("lease-turn".into()),
                        since: crate::asks::now_rfc3339(now),
                    },
                );
            })
            .unwrap();
        let call = |tool: &str, args: Value, turn: Option<&str>| {
            let send = |_: &crate::asks::tools::TellSend<'_>| Ok(json!({"ok": true}));
            let wake_chain = |_: &str, _: &str, _: &str| None;
            let clock = Utc::now;
            let sleep = || {};
            let ctx = crate::asks::tools::ToolContext {
                store: &store,
                world: &world,
                caller: REQUESTER,
                now,
                send: &send,
                wake_chain: &wake_chain,
                clock: &clock,
                sleep: &sleep,
                wait: true,
                facade: crate::asks::tools::FACADE_DELEGATIONS,
            };
            let mut body = json!({"tool": tool, "arguments": args, "action_id": "auto-0123456789abcdef0123456789abcdef"});
            if let Some(turn) = turn {
                body["turn_id"] = json!(turn);
            }
            crate::asks::tools::handle(&ctx, body.to_string().as_bytes())
        };
        let published = call(ARTIFACT_PUBLISH, json!({"path": "plan.md", "kind": "plan"}), Some("codex-turn-9"));
        assert_eq!(published["ok"], true, "{published}");
        assert_eq!(published["scope"], json!({"kind": "project", "id": "alpha"}));
        let event = host.events.borrow()[0].1.clone();
        assert_eq!(event["producer"]["sessionId"], REQUESTER);
        assert_eq!(event["producer"]["displayName"], "Eva");
        assert_eq!(event["producer"]["turnId"], "codex-turn-9", "the call's own turn wins");
        assert_eq!(event["producer"]["askId"], "ask-77");
        assert_eq!(event["producer"]["model"], "deepseek-v4");
        assert_eq!(event["kind"], "plan");
        // Without call metadata (Claude): the lease's turn.
        std::fs::write(workspace.join("plan.md"), "# Plan v2\n").unwrap();
        let later = std::time::SystemTime::now() + std::time::Duration::from_secs(5);
        std::fs::File::options().write(true).open(workspace.join("plan.md")).unwrap().set_modified(later).unwrap();
        let second = call(ARTIFACT_PUBLISH, json!({"path": "plan.md", "action_id": "model-key-1"}), None);
        assert_eq!(second["version"], 2, "{second}");
        assert_eq!(second["action_id"], "model-key-1");
        assert_eq!(host.events.borrow()[1].1["producer"]["turnId"], "lease-turn");
        let listed = call(ARTIFACT_LIST, json!({}), None);
        assert_eq!(listed["items"][0]["latest_version"], 2, "{listed}");
        let read = call(ARTIFACT_READ, json!({"ref": second["ref"]}), None);
        assert_eq!(read["text"], "# Plan v2\n");
        // Every defined tool is listed for both runtimes by the facade.
        for runtime in [ToolRuntime::Codex, ToolRuntime::Claude] {
            let listed = crate::agent_bus::mcp::tools_for(runtime, true);
            for tool in TOOLS {
                let count = listed["tools"].as_array().unwrap().iter().filter(|item| item["name"] == *tool).count();
                assert_eq!(count, 1, "{tool}");
            }
        }
        let _ = std::fs::remove_dir_all(world_dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }
}

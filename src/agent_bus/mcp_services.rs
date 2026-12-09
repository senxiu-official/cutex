//! `service_*` MCP tools: agents register the web services they start.
//! Caller identity comes from the authenticated runtime (Agent Bus), never
//! from arguments; the Bus serves `POST /api/services/v1`.

use serde::Deserialize;
use serde_json::json;
use serde_json::Map;
use serde_json::Value;

pub(super) const REGISTER: &str = "service_register";
pub(super) const UPDATE: &str = "service_update";
pub(super) const TOUCH: &str = "service_touch";
pub(super) const STOP: &str = "service_stop";
pub(super) const RESTART: &str = "service_restart";
pub(super) const UNREGISTER: &str = "service_unregister";
pub(super) const LIST: &str = "service_list";
pub(super) const PATH: &str = "/api/services/v1";

pub(super) fn is_tool(name: &str) -> bool {
    matches!(name, REGISTER | UPDATE | RESTART | STOP | TOUCH | UNREGISTER | LIST)
}

fn tile_schema(nullable: bool) -> Value {
    json!({"type": if nullable { json!(["object","null"]) } else { json!("object") },"description":"Home page tile (all fields optional): title ≤60, subtitle ≤120, lines ≤3×≤120, badge ≤12, image (PNG/JPEG/WebP path), progress {value 0–1, label ≤40}, actions ≤3×{label ≤20, path} (opened in the app), refreshSeconds ≥60, sizes [s,m,w,l]. Paths are inside this service and start with '/' (no URLs); unknown fields are dropped."})
}

fn tile_path_schema(nullable: bool) -> Value {
    json!({"type": if nullable { json!(["string","null"]) } else { json!("string") },"description":"Path in this service that serves a live tile as JSON (same fields, ≤16 KiB), polled by cutex. Default /.well-known/cutex-tile.json when `tile` is not set."})
}

fn scope_schema(update: bool) -> Value {
    let description = if update {
        "Set project to turn a service you manage (of your current project) into a project service; only the owner turns it back into session."
    } else {
        "Who manages it besides the owner. session: only you. project: also your project's current Director (whoever holds the seat at the time; it sees the command, cwd and env keys) and you while you are in the project; it is not reclaimed when you are archived. Default: project when you are the current Director of one project, otherwise session; project needs a current project (project_scope_unavailable). Re-registering keeps the existing scope."
    };
    json!({"type":"string","enum":["session","project"],"description":description})
}

fn command_schema() -> Value {
    json!({"description":"For runtime managed: a shell command line, or an argv array. `{port}` is replaced by the service port and PORT is set; the server must listen on that port.","anyOf":[{"type":"string"},{"type":"array","items":{"type":"string"}}]})
}

pub(super) fn tools() -> Vec<Value> {
    vec![
        json!({"name":REGISTER,"description":"Register a service the owner can open and monitor. Omit port to allocate one. Bind to 127.0.0.1; managed commands receive PORT and HOST. With external (default), run the process yourself. Managed runs command, restarts on crash, and starts on owner open. Vite requires --port {port} --strictPort. For a single page, chart or image, use artifact_publish show:true. Static serves an absolute root with no port, command or env. Roots outside your cwd or project require owner approval. The user home, filesystem roots and Cutex home are refused except for your Cutex scratch cwd. Validation precedes approval. Ephemeral services expire when idle or archived. Persistent may need owner approval. Specify purpose background for infrastructure: new persistent managed services default to 24h for foreground or unspecified, and forever for background. Workers default to forever. Proxy visits and viewing leases count as use; only proxy visits wake an idle stop. Use idle_stop_preset forever for direct-port-only services. Link the returned cutex:service/ link. Re-register your slug to update it while preserving owner organization. Managed commands run outside your sandbox. Unless you have full access and approval never, the owner must approve. Waits up to 2 minutes, then may return approval_required and approval_id. Retry the identical call after approval. Use service_unregister to remove a retired service.","inputSchema":{"type":"object","properties":{
            "slug":{"type":"string","description":"Stable id, unique on this host: a-z, 0-9 and '-', e.g. `myapp-web`."},
            "display_name":{"type":"string","description":"Human name; defaults to the slug."},
            "reveal":{"type":"boolean","description":"Request that the owner see this page (rate limited)."},
            "port":{"type":"integer","minimum":1,"maximum":65535,"description":"Omit to get a free port allocated."},
            "path":{"type":"string","description":"URL path to open and health-check, e.g. `/` or `/health`."},
            "runtime":{"type":"string","enum":["external","managed","worker","static"],"description":"Default external. worker runs a portless background command: omit port/path/root/tile_path; it has no web view and persistent workers default to idle forever."},
            "root":{"type":"string","description":"Absolute static directory or .html file. Inside your cwd or project workspace: no approval; elsewhere (outside the cutex home, not a filesystem root or the user home): owner approval."},
            "lifetime":{"type":"string","enum":["ephemeral","persistent"]},
            "purpose":{"type":"string","enum":["foreground","background"],"description":"Optional hint for a persistent service only. Foreground is something the owner opens or uses; background is infrastructure."},
            "idle_stop_preset":{"type":"string","enum":["1h","24h","7d","forever"],"description":"Persistent managed or worker only. New persistent managed services with foreground or unspecified purpose default to 24h. Background and workers default to forever; idle stops the process but preserves registration and port. Proxy visits wake it. Direct port traffic cannot wake or renew it; use forever for direct-port-only services or always-needed backends."},
            "idle_ttl_minutes":{"type":"integer","minimum":5,"description":"Ephemeral idle TTL to request, in minutes. The host refuses values above its configured maximum."},
            "command":command_schema(),
            "cwd":{"type":"string","description":"Absolute working directory for managed."},
            "env":{"type":"object","additionalProperties":{"type":"string"},"description":"Extra environment for managed (values are never shown back)."},
            "tile":tile_schema(false),
            "tile_path":tile_path_schema(false),
            "scope":scope_schema(false)
        },"required":["slug"],"additionalProperties":false}}),
        json!({"name":UPDATE,"description":"Change a service you manage (port, path, name, command, cwd, env, lifetime, idle TTL, tile, scope): Check service_list youMayManage for the services you can change. Upgrading lifetime to persistent may require owner approval (owner setting); approvals follow your own permissions. `path`/`cwd`/`command`/`tile`/`tile_path` null clears; env entries merge, null removes a key. Changing what a managed service runs (runtime, command, cwd, env) needs the owner's approval like registering it; restating unchanged values does not. To restart it unchanged (e.g. after editing its code) use service_restart.","inputSchema":{"type":"object","properties":{
            "slug":{"type":"string"},
            "reason":{"type":"string","maxLength":500},
            "display_name":{"type":"string"},
            "port":{"type":"integer","minimum":1,"maximum":65535},
            "path":{"type":["string","null"]},
            "runtime":{"type":"string","enum":["external","managed","worker","static"]},
            "root":{"type":"string","description":"Absolute static directory or .html file. Inside your cwd or project workspace: no approval; elsewhere (outside the cutex home, not a filesystem root or the user home): owner approval."},
            "lifetime":{"type":"string","enum":["ephemeral","persistent"]},
            "idle_stop_preset":{"type":"string","enum":["1h","24h","7d","forever"],"description":"Persistent managed or worker only. New persistent managed services with foreground or unspecified purpose default to 24h. Background and workers default to forever; idle stops the process but preserves registration and port. Proxy visits wake it. Direct port traffic cannot wake or renew it; use forever for direct-port-only services or always-needed backends."},
            "idle_ttl_minutes":{"type":"integer","minimum":5,"description":"Ephemeral idle TTL to request, in minutes. The host refuses values above its configured maximum."},
            "command":command_schema(),
            "cwd":{"type":["string","null"]},
            "env":{"type":"object","additionalProperties":{"type":["string","null"]}},
            "tile":tile_schema(true),
            "tile_path":tile_path_schema(true),
            "scope":scope_schema(true)
        },"required":["slug"],"additionalProperties":false}}),
        json!({"name":TOUCH,"description":"Record real use of a service you manage. Returns the use time and idle deadline. Touch preserves sleeping, stopped and running states. Use it after publishing static content or completing an update to externally written files.","inputSchema":{"type":"object","properties":{"slug":{"type":"string"},"reason":{"type":"string","maxLength":500}},"required":["slug"],"additionalProperties":false}}),
        json!({"name":STOP,"description":"Stop a managed service or worker you may manage. Stops it until the owner starts it again. Check service_list for youMayManage.","inputSchema":{"type":"object","properties":{"slug":{"type":"string"},"reason":{"type":"string","maxLength":500}},"required":["slug"],"additionalProperties":false}}),
        json!({"name":RESTART,"description":"Restart a managed service you may manage (e.g. after editing its code), or wake it from idle sleep, with its unchanged command, cwd and env. No owner approval: the approval that let the command run covers its restarts. The call returns once the restart is requested; cutex stops the running process and starts it again about a second later (check service_list for health and process.startedAt). Refused for external and static services (not_managed: restart your own process) and for a service the owner stopped (service_stopped: only the owner starts it again). To change what it runs, use service_update instead (it restarts the service itself). Only services you manage (service_list youMayManage).","inputSchema":{"type":"object","properties":{"slug":{"type":"string"},"reason":{"type":"string","maxLength":500}},"required":["slug"],"additionalProperties":false}}),
        json!({"name":UNREGISTER,"description":"Remove a service you manage (managed ones are stopped): Check service_list youMayManage for the services you can remove. Removing a persistent project service another agent registered needs the owner's confirmation (waits like other approvals, else approval_required).","inputSchema":{"type":"object","properties":{"slug":{"type":"string"},"reason":{"type":"string","maxLength":500}},"required":["slug"],"additionalProperties":false}}),
        json!({"name":LIST,"description":"List web services you may use, with lifetime, cutex:service/ link, port, URL and health (reachable/unreachable/starting/stopped/stoppedIdle): your own, your project's (outside a project: those of the cutex agents you created and the ones they created; native subagents are not cutex agents) and the owner's shared ones. Each has ownerScope and youMayManage for updates, restart, stop, touch and unregister. Current Directors and project-admin Personal Assistants can manage their projects' services in either scope. Command, cwd and env keys are shown only for services you may manage. Persistent managed views include idleStopPreset, lastUsedAt, lastUseKind, lastTrafficAt, idleStopAt and stoppedIdleAt. Idle sleep keeps the registration and port; proxy traffic wakes it, but direct port access cannot wake it or count as use. Use forever for direct-port-only services. Check it before starting a server to reuse an existing one.","inputSchema":{"type":"object","properties":{"mine":{"type":"boolean","description":"Only services you registered."}},"required":[],"additionalProperties":false}}),
    ]
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolArgs {
    #[serde(default)]
    idle_stop_preset: Option<String>,
    #[serde(default)]
    slug: Option<String>,
    reason: Option<String>,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default)]
    port: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    path: Option<Value>,
    #[serde(default)]
    runtime: Option<String>,
    #[serde(default)]
    root: Option<String>,
    #[serde(default)]
    lifetime: Option<String>,
    #[serde(default)]
    purpose: Option<String>,
    #[serde(default)]
    idle_ttl_minutes: Option<u32>,
    #[serde(default)]
    reveal: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    command: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    cwd: Option<Value>,
    #[serde(default)]
    env: Option<Value>,
    #[serde(default)]
    mine: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    tile: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    tile_path: Option<Value>,
    #[serde(default)]
    scope: Option<String>,
}

/// Keeps an explicit `null` as `Some(Value::Null)`.
fn present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

/// Translate tool arguments into the Bus request body.
pub(super) fn request_body(name: &str, args: Value) -> anyhow::Result<Value> {
    let args = if args.is_null() { json!({}) } else { args };
    let parsed: ToolArgs = serde_json::from_value(args)?;
    let op = match name {
        REGISTER => "register",
        UPDATE => "update",
        RESTART => "restart",
        STOP => "stop",
        TOUCH => "touch",
        UNREGISTER => "unregister",
        LIST => "list",
        _ => anyhow::bail!("unsupported services tool"),
    };
    let mut out = Map::new();
    if op == "list" {
        anyhow::ensure!(
            parsed.slug.is_none()
                && parsed.display_name.is_none()
                && parsed.port.is_none()
                && parsed.path.is_none()
                && parsed.runtime.is_none()
                && parsed.command.is_none()
                && parsed.cwd.is_none()
                && parsed.env.is_none()
                && parsed.root.is_none()
                && parsed.lifetime.is_none()
                && parsed.purpose.is_none()
                && parsed.idle_ttl_minutes.is_none() && parsed.idle_stop_preset.is_none()
                && parsed.reveal.is_none()
                && parsed.tile.is_none()
                && parsed.tile_path.is_none()
                && parsed.scope.is_none() && parsed.reason.is_none(),
            "list takes only `mine`"
        );
        if let Some(mine) = parsed.mine {
            out.insert("mine".into(), json!(mine));
        }
        return Ok(json!({"op": op, "args": out}));
    }
    anyhow::ensure!(parsed.mine.is_none(), "`mine` is only for list");
    let slug = parsed
        .slug
        .filter(|slug| !slug.trim().is_empty())
        .ok_or_else(|| anyhow::anyhow!("slug is required"))?;
    out.insert("slug".into(), json!(slug));
    if let Some(reason) = parsed.reason {
        anyhow::ensure!(matches!(op, "update" | "restart" | "stop" | "touch" | "unregister"), "reason is only for update, restart, stop, touch or unregister");
        crate::services::change_notice::validate_reason(Some(&reason)).map_err(|e| anyhow::anyhow!(e))?;
        out.insert("reason".into(), json!(reason));
    }
    if matches!(op, "unregister" | "restart" | "stop" | "touch") {
        anyhow::ensure!(
            parsed.display_name.is_none()
                && parsed.port.is_none()
                && parsed.path.is_none()
                && parsed.runtime.is_none()
                && parsed.command.is_none()
                && parsed.cwd.is_none()
                && parsed.env.is_none()
                && parsed.root.is_none()
                && parsed.lifetime.is_none()
                && parsed.purpose.is_none()
                && parsed.idle_ttl_minutes.is_none() && parsed.idle_stop_preset.is_none()
                && parsed.reveal.is_none()
                && parsed.tile.is_none()
                && parsed.tile_path.is_none()
                && parsed.scope.is_none(),
            "{op} takes `slug` and optional `reason`"
        );
        return Ok(json!({"op": op, "args": out}));
    }
    if let Some(value) = parsed.display_name {
        out.insert("displayName".into(), json!(value));
    }
    if let Some(value) = parsed.port {
        out.insert("port".into(), value);
    }
    if let Some(value) = parsed.root {
        out.insert("root".into(), json!(value));
    }
    if let Some(value) = parsed.lifetime {
        out.insert("lifetime".into(), json!(value));
    }
    if let Some(value) = parsed.purpose {
        anyhow::ensure!(op == "register", "purpose is only for register");
        out.insert("purpose".into(), json!(value));
    }
    if let Some(value) = parsed.idle_ttl_minutes {
        out.insert("idleTtlMinutes".into(), json!(value));
    }
    if let Some(value) = parsed.idle_stop_preset {
        crate::services::idle::IdleStopPreset::parse(&value).map_err(|e| anyhow::anyhow!(e))?;
        out.insert("idleStopPreset".into(), json!(value));
    }
    if let Some(value) = parsed.reveal {
        anyhow::ensure!(op == "register", "reveal is only for register");
        out.insert("reveal".into(), json!(value));
    }
    if let Some(value) = parsed.runtime {
        out.insert("runtime".into(), json!(value));
    }
    if let Some(value) = parsed.scope {
        anyhow::ensure!(
            matches!(value.as_str(), "session" | "project"),
            "scope must be session or project"
        );
        out.insert("ownerScope".into(), json!(value));
    }
    for (key, value) in [
        ("path", parsed.path),
        ("command", parsed.command),
        ("cwd", parsed.cwd),
        ("tile", parsed.tile),
        ("tilePath", parsed.tile_path),
    ] {
        if let Some(value) = value {
            anyhow::ensure!(
                op == "update" || !value.is_null(),
                "`{key}` must not be null"
            );
            out.insert(key.into(), value);
        }
    }
    if let Some(value) = parsed.env {
        out.insert("env".into(), value);
    }
    Ok(json!({"op": op, "args": out}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reason_is_forwarded_only_for_the_three_change_tools() {
        for tool in [UPDATE, RESTART, UNREGISTER] {
            let body = request_body(tool, json!({"slug":"web","reason":"replace worker"})).unwrap();
            assert_eq!(body["args"]["reason"], "replace worker");
        }
        for tool in [REGISTER, LIST] {
            assert!(request_body(tool, json!({"slug":"web","reason":"no"})).is_err());
        }
        assert!(request_body(RESTART, json!({"slug":"web","reason":"a".repeat(501)})).is_err());
    }

    #[test]
    fn tool_schemas_are_closed_and_take_no_caller_authority() {
        for tool in tools() {
            assert_eq!(tool["inputSchema"]["additionalProperties"], false);
            for key in [
                "owner",
                "owner_cutex_session_id",
                "project_id",
                "caller",
                "action_id",
                "revision",
            ] {
                assert!(tool["inputSchema"]["properties"].get(key).is_none());
            }
            assert!(is_tool(tool["name"].as_str().unwrap()));
        }
    }

    #[test]
    fn idle_presets_are_validated_and_mapped_only_for_mutations() {
        for preset in ["1h", "24h", "7d", "forever"] {
            for tool in [REGISTER, UPDATE] {
                let body = request_body(tool, json!({"slug":"web", "idle_stop_preset":preset})).unwrap();
                assert_eq!(body["args"]["idleStopPreset"], preset);
                assert!(body["args"].get("idle_stop_preset").is_none());
            }
            for tool in [LIST, RESTART, UNREGISTER] {
                assert!(request_body(tool, json!({"slug":"web", "idle_stop_preset":preset})).is_err());
            }
        }
        for value in [json!("2h"), json!(1), json!(true)] {
            assert!(request_body(REGISTER, json!({"slug":"web", "idle_stop_preset":value})).is_err());
        }
        for tool in tools().into_iter().filter(|tool| [REGISTER, UPDATE].contains(&tool["name"].as_str().unwrap())) {
            assert_eq!(tool["inputSchema"]["properties"]["idle_stop_preset"]["enum"], json!(["1h", "24h", "7d", "forever"]));
        }
    }

    #[test]
    fn arguments_translate_to_bus_requests() {
        let body = request_body(
            REGISTER,
            json!({"slug":"web","display_name":"Web","runtime":"managed","command":["node","s.js"],"env":{"A":"1"}}),
        )
        .unwrap();
        assert_eq!(body["op"], "register");
        assert_eq!(body["args"]["displayName"], "Web");
        assert_eq!(body["args"]["runtime"], "managed");
        assert_eq!(body["args"]["command"], json!(["node", "s.js"]));
        let ttl =
            request_body(REGISTER, json!({"slug":"preview","idle_ttl_minutes":480})).unwrap();
        assert_eq!(ttl["args"]["idleTtlMinutes"], 480);
        let update = request_body(UPDATE, json!({"slug":"web","path":null})).unwrap();
        assert_eq!(update["args"]["path"], Value::Null);
        assert!(request_body(REGISTER, json!({"slug":"web","path":null})).is_err());
        let tiled = request_body(
            REGISTER,
            json!({"slug":"web","tile":{"title":"Build"},"tile_path":"/tile.json"}),
        )
        .unwrap();
        assert_eq!(tiled["args"]["tile"], json!({"title":"Build"}));
        assert_eq!(tiled["args"]["tilePath"], "/tile.json");
        let cleared = request_body(UPDATE, json!({"slug":"web","tile":null,"tile_path":null})).unwrap();
        assert_eq!(cleared["args"]["tile"], Value::Null);
        assert_eq!(cleared["args"]["tilePath"], Value::Null);
        assert!(request_body(REGISTER, json!({"slug":"web","tile":null})).is_err());
        assert!(request_body(UNREGISTER, json!({"slug":"web","tile":{}})).is_err());
        assert!(request_body(LIST, json!({"tile_path":"/x"})).is_err());
        assert!(request_body(REGISTER, json!({"display_name":"x"})).is_err());
        assert!(
            request_body(REGISTER, json!({"slug":"web","owner_cutex_session_id":"x"})).is_err()
        );
        assert!(request_body(UNREGISTER, json!({"slug":"web","port":3})).is_err());
        assert_eq!(
            request_body(UNREGISTER, json!({"slug":"web"})).unwrap()["op"],
            "unregister"
        );
        assert_eq!(
            request_body(RESTART, json!({"slug":"web"})).unwrap(),
            json!({"op":"restart","args":{"slug":"web"}})
        );
        assert!(request_body(RESTART, json!({"slug":"web","command":"x"})).is_err());
        assert!(request_body(RESTART, json!({})).is_err());
        let scoped = request_body(REGISTER, json!({"slug":"board","scope":"project"})).unwrap();
        assert_eq!(scoped["args"]["ownerScope"], "project");
        assert!(scoped["args"].get("scope").is_none());
        assert_eq!(
            request_body(UPDATE, json!({"slug":"board","scope":"project"})).unwrap()["args"]["ownerScope"],
            "project"
        );
        assert!(request_body(REGISTER, json!({"slug":"board","scope":"team"})).is_err());
        assert!(request_body(UNREGISTER, json!({"slug":"board","scope":"project"})).is_err());
        assert!(request_body(LIST, json!({"scope":"project"})).is_err());
        assert_eq!(
            request_body(LIST, json!({})).unwrap(),
            json!({"op":"list","args":{}})
        );
        assert_eq!(request_body(LIST, Value::Null).unwrap()["op"], "list");
        assert!(request_body(LIST, json!({"slug":"x"})).is_err());
        assert_eq!(
            request_body(LIST, json!({"mine":true})).unwrap()["args"]["mine"],
            true
        );
    }
}

//! Provider account vocabulary belongs at the model boundary. The Bus, its
//! permission catalog, idempotency hashes, and stored receipts keep their wire
//! spelling for older Native bundles. Remove aliases only after those pins retire.
use super::ToolRefusal;
use serde_json::Value;

pub(crate) const CATALOG_VERSION: u32 = 2;

const NAMES: &[(&str, &str)] = &[
    ("profile_list", "account_list"),
    ("pa_profile_quota", "pa_account_quota"),
    ("pa_profile_suggest", "pa_account_suggest"),
];

pub(super) fn bus_name(name: &str) -> &str {
    NAMES
        .iter()
        .find(|(_, public)| name == *public)
        .map_or(name, |pair| pair.0)
}

// Only static first-party definitions, after role filtering. Never apply this
// to a caller's schema, script, approval, result, or any dynamic tool.
pub(crate) fn catalog(mut list: Value) -> Value {
    let Some(tools) = list["tools"].as_array_mut() else {
        return list;
    };
    for tool in tools {
        let Some(name) = tool["name"].as_str() else {
            continue;
        };
        if NAMES.iter().any(|(wire, _)| name == *wire)
            || matches!(
                name,
                "agent_list"
                    | "agent_create"
                    | "member_replace"
                    | "workflow_start"
                    | "pa_self_action"
                    | "pa_project_manage"
                    | "pa_reset_credit_list"
                    | "pa_reset_credit_request"
            )
        {
            definition(tool);
        }
    }
    list
}

fn definition(value: &mut Value) {
    match value {
        Value::String(s) if s.contains("profile") => *s = s.replace("profile", "account"),
        Value::Array(items) => items.iter_mut().for_each(definition),
        Value::Object(obj) => {
            for key in ["profile", "profileId", "default_profile"] {
                if let Some(field) = obj.remove(key) {
                    obj.insert(key.replace("profile", "account"), field);
                }
            }
            obj.values_mut().for_each(definition);
        }
        _ => {}
    }
}

// Normalize before child checks, role checks, receipt lookup or action-id derivation.
// Unknown fields still reach the existing strict parsers. Ambiguous calls do not.
pub(super) fn request(name: &str, mut args: Value) -> Result<(&str, Value), ToolRefusal> {
    let name = bus_name(name);
    let (path, public, wire) = match name {
        "agent_create" => ("", "account", "profile"),
        "member_replace" => ("/successor", "account", "profile"),
        "workflow_start" => ("", "default_account", "default_profile"),
        "pa_profile_quota"
        | "pa_profile_suggest"
        | "pa_reset_credit_list"
        | "pa_reset_credit_request" => ("", "accountId", "profileId"),
        "pa_project_manage" if args["operation"]["kind"] == "createProject" => {
            ("/operation/setup/director", "account", "profile")
        }
        "pa_project_manage" if args["operation"]["kind"] == "createHelper" => {
            ("/operation/spec", "account", "profile")
        }
        "pa_self_action"
            if matches!(
                args["operation"]["kind"].as_str(),
                Some("account" | "profile")
            ) =>
        {
            args["operation"]["kind"] = Value::from("profile");
            ("/operation", "account", "profile")
        }
        _ => return Ok((name, args)),
    };
    if let Some(obj) = args.pointer_mut(path).and_then(Value::as_object_mut) {
        if let Some(value) = obj.remove(public) {
            if obj.contains_key(wire) {
                return Err(ToolRefusal {
                    code: "invalid_arguments",
                    detail: format!(
                        "The provider account was specified twice. Supply only {public}."
                    ),
                });
            }
            obj.insert(wire.into(), value);
        }
    }
    Ok((name, args))
}

// Only visit known receipt containers. In particular, workflow return values,
// scripts, logs, notes, arbitrary settings and ID-keyed maps are opaque.
pub(super) fn reply(name: &str, result: &mut Value) {
    let name = bus_name(name);
    match name {
        "workflow_start" | "workflow_list" | "workflow_read" | "workflow_stop" => {
            fields(result);
            errors(result);
            if let Some(runs) = result.get_mut("runs").and_then(Value::as_array_mut) {
                for run in runs {
                    fields(run);
                    errors(run);
                }
            }
            if let Some(steps) = result.get_mut("steps").and_then(Value::as_array_mut) {
                for step in steps {
                    errors(step);
                }
            }
        }
        "agent_list"
        | "cutex_agent_management"
        | "agent_create"
        | "member_replace"
        | "member_runtime"
        | "member_settings"
        | "agent_restore"
        | "agent_archive"
        | "action_status"
        | "profile_list"
        | "pa_profile_quota"
        | "pa_profile_suggest"
        | "pa_reset_credit_list"
        | "pa_reset_credit_request"
        | "pa_project_manage"
        | "pa_project_action_status"
        | "pa_self"
        | "pa_self_action"
        | "pa_self_action_read" => receipt(result),
        _ if name.starts_with("pa_")
            || matches!(name, "web_search" | "agent_delegate" | "delegation_read") =>
        {
            errors(result)
        }
        _ => {}
    }
}

fn receipt(value: &mut Value) {
    if let Some(rows) = value.as_array_mut() {
        rows.iter_mut().for_each(receipt);
        return;
    }
    fields(value);
    errors(value);
    let Some(row) = value.as_object_mut() else {
        return;
    };
    for key in [
        "result",
        "response",
        "receipt",
        "outcome",
        "data",
        "member",
        "members",
        "agent",
        "observation",
        "agents",
        "directory",
        "requester",
        "target",
        "successor",
        "predecessor",
        "details",
        "failure",
        "failure_event",
        "event",
        "approval",
        "proposal",
        "intent",
        "lastError",
        "ownerSettlement",
        "account_pick",
        "accountPick",
        "ranking",
        "candidates",
        "excluded",
        "action",
        "operation",
        "config",
        "accountAccess",
        "accountAccessScope",
        "sessionSettings",
        "suggestion",
        "setup",
        "director",
        "spec",
        "settings",
        "runtime",
        "session",
        "assistant",
        "selection",
        "before",
        "after",
        "changes",
        "warning",
        "warnings",
        "decision",
        "state",
        "status",
    ] {
        if let Some(child) = row.get_mut(key) {
            receipt(child);
        }
    }
}

fn fields(value: &mut Value) {
    let Some(row) = value.as_object_mut() else {
        return;
    };
    for key in [
        "profile",
        "profiles",
        "profileId",
        "profileName",
        "profileAccess",
        "profileAccessScope",
        "profileAccessExcluded",
        "profileIds",
        "currentProfileId",
        "configuredProfile",
        "originalConfiguredProfile",
        "profileOutsideProjectScope",
        "name_is_profile",
        "nameTakenByProfile",
        "profile_pick",
        "profilePick",
        "step_profiles",
        "configured_profile",
        "observed_runtime_profile",
        "profile_id",
        "profile_name",
        "targetProfile",
    ] {
        if let Some(field) = row.remove(key) {
            row.entry(
                key.replace("profile", "account")
                    .replace("Profile", "Account"),
            )
            .or_insert(field);
        }
    }
    if row.get("kind").and_then(Value::as_str) == Some("profile") {
        row.insert("kind".into(), Value::from("account"));
    }
}

fn errors(value: &mut Value) {
    let Some(row) = value.as_object_mut() else {
        return;
    };
    // A saved PA action may carry the Management wording in lastError.
    if let Some(message) = row
        .get("code")
        .and_then(Value::as_str)
        .and_then(crate::personal_assistants::account_error_message)
    {
        if row
            .get("message")
            .and_then(Value::as_str)
            .is_some_and(|s| s.contains("Profile"))
        {
            row.insert("message".into(), Value::from(message));
        }
    }
    for key in [
        "code",
        "reasonCode",
        "availabilityReason",
        "reason_code",
        "errorCode",
        "error",
        "reason",
        "field",
    ] {
        // A workflow reason is supplied by the author. Quota rankings use
        // reason as a machine-readable code only for an unknown reading.
        if key == "reason" && row.get("state").and_then(Value::as_str) != Some("unknown") {
            continue;
        }
        match row.get_mut(key) {
            Some(Value::String(code))
                if code.contains("profile")
                    && code.bytes().all(|c| c.is_ascii_lowercase() || c == b'_') =>
            {
                *code = code.replace("profile", "account");
            }
            Some(child @ Value::Object(_)) => errors(child),
            _ => {}
        }
    }
    for key in [
        "message",
        "detail",
        "name_warning",
        "staleReason",
        "stale_reason",
    ] {
        if let Some(Value::String(message)) = row.get_mut(key) {
            if message.contains("profile") || message.contains("Profile") {
                *message = message
                    .replace("`profile`", "`account`")
                    .replace("`profileId`", "`accountId`")
                    .replace("`default_profile`", "`default_account`")
                    .replace("profileId: ", "accountId: ")
                    .replace(".profile: ", ".account: ")
                    .replace("targetProfile", "targetAccount");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn complete_agent_catalog_announces_only_account_spellings() {
        use crate::asks::tools::ToolRuntime;
        for runtime in [ToolRuntime::Codex, ToolRuntime::Claude] {
            let original = super::super::tools_for(runtime, true);
            let visible = catalog(original.clone());
            let tools = visible["tools"].as_array().unwrap();
            for tool in tools {
                assert!(
                    !tool.to_string().to_lowercase().contains("profile"),
                    "{}",
                    tool["name"]
                );
            }
            for &(wire, public) in NAMES {
                assert!(
                    original["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|t| t["name"] == wire)
                );
                assert_eq!(tools.iter().filter(|t| t["name"] == public).count(), 1);
                assert_eq!(
                    request(public, json!({})).unwrap(),
                    request(wire, json!({})).unwrap()
                );
            }
            let properties = |name: &str| {
                &tools.iter().find(|t| t["name"] == name).unwrap()["inputSchema"]["properties"]
            };
            assert!(properties("agent_create")["account"].is_object());
            assert!(properties("member_replace")["successor"]["properties"]["account"].is_object());
            assert!(properties("workflow_start")["default_account"].is_object());
            assert!(properties("pa_account_quota")["accountId"].is_object());
        }
    }

    #[test]
    fn only_typed_positions_reach_the_same_bus_request() {
        for (name, new, old) in [
            (
                "agent_create",
                json!({"account":"p"}),
                json!({"profile":"p"}),
            ),
            (
                "member_replace",
                json!({"successor":{"account":"p"}}),
                json!({"successor":{"profile":"p"}}),
            ),
            (
                "workflow_start",
                json!({"default_account":"p","args":{"account":"data"}}),
                json!({"default_profile":"p","args":{"account":"data"}}),
            ),
            (
                "pa_self_action",
                json!({"operation":{"kind":"account","account":"p"}}),
                json!({"operation":{"kind":"profile","profile":"p"}}),
            ),
            (
                "pa_project_manage",
                json!({"operation":{"kind":"createHelper","spec":{"account":"p"}}}),
                json!({"operation":{"kind":"createHelper","spec":{"profile":"p"}}}),
            ),
            (
                "pa_project_manage",
                json!({"operation":{"kind":"createProject","setup":{"director":{"account":"p"}}}}),
                json!({"operation":{"kind":"createProject","setup":{"director":{"profile":"p"}}}}),
            ),
        ] {
            assert_eq!(request(name, new).unwrap(), (name, old.clone()));
            assert_eq!(request(name, old.clone()).unwrap(), (name, old));
        }
        for name in [
            "pa_account_quota",
            "pa_account_suggest",
            "pa_reset_credit_list",
            "pa_reset_credit_request",
        ] {
            assert_eq!(
                request(name, json!({"accountId":"id"})).unwrap().1,
                json!({"profileId":"id"})
            );
            assert!(request(name, json!({"accountId":"id","profileId":"id"})).is_err());
        }
        assert!(request("agent_create", json!({"account":"p","profile":"q"})).is_err());
        assert!(
            request(
                "member_replace",
                json!({"successor":{"profile":null,"account":"p"}})
            )
            .is_err()
        );
    }

    #[test]
    fn pa_availability_uses_account_codes_in_the_agent_view() {
        for (stored, shown) in [
            ("profile_unavailable", "account_unavailable"),
            (
                "assistant_profile_runtime_unsupported",
                "assistant_account_runtime_unsupported",
            ),
            ("runtime_unavailable", "runtime_unavailable"),
        ] {
            let mut pa = json!({"result":{"availabilityReason":stored}});
            reply("pa_self", &mut pa);
            assert_eq!(pa["result"]["availabilityReason"], shown);
        }
    }

    #[test]
    fn agent_view_keeps_names_original_data_and_opaque_results() {
        let mut value = json!({"agents":[{"profile":"a-profile", "name_is_profile":true, "profileOutsideProjectScope":true}]});
        reply("agent_list", &mut value);
        assert_eq!(
            value,
            json!({"agents":[{"account":"a-profile", "name_is_account":true, "accountOutsideProjectScope":true}]})
        );
        let mut status = json!({"result":{"code":"profile_required","detail":"Set `profile`","profile_pick":{"picked":"profile"}}});
        reply("action_status", &mut status);
        assert_eq!(
            status,
            json!({"result":{"code":"account_required","detail":"Set `account`","account_pick":{"picked":"profile"}}})
        );
        let mut ranking = json!({"result":{"data":[{"members":[{"profile":"p"}]}],"ranking":{"candidates":[{"profile":"p","profileId":"id"}],
            "excluded":[{"profile":"q","reason":"quota_stale"}]}}});
        reply("account_list", &mut ranking);
        assert_eq!(ranking["result"]["data"][0]["members"][0]["account"], "p");
        assert_eq!(
            ranking["result"]["ranking"]["candidates"][0],
            json!({"account":"p","accountId":"id"})
        );
        assert_eq!(ranking["result"]["ranking"]["excluded"][0]["account"], "q");
        let data = json!({"profile":"profile","code":"profile_required"});
        let mut runtime = json!({"outcome":{"receipt":{"result":{
            "observation":{"profile":"Running"},
            "agent":{"spec":{"profile":"Configured"}}
        }}}});
        reply("member_runtime", &mut runtime);
        let changed = &runtime["outcome"]["receipt"]["result"];
        assert_eq!(changed["observation"]["account"], "Running");
        assert_eq!(changed["agent"]["spec"]["account"], "Configured");
        let mut pending = json!({"result":{"proposal":{"intent":{"operation":{
            "kind":"profile","profile":"new"
        }}},"lastError":{"code":"profile_outside_scope","message":"This Profile is outside the grant."}}});
        reply("pa_self_action_read", &mut pending);
        assert_eq!(
            pending["result"]["proposal"]["intent"]["operation"],
            json!({"kind":"account","account":"new"})
        );
        assert_eq!(
            pending["result"]["lastError"]["code"],
            "account_outside_scope"
        );
        assert!(!pending.to_string().to_lowercase().contains("profile"));
        let mut workflow = json!({"reason":"profile","result":data,"steps":[{"result":data}],"script":"return {profile: 0}"});
        let original = workflow.clone();
        reply("workflow_read", &mut workflow);
        assert_eq!(workflow, original);
        let mut pa = json!({"result":{"config":{"profile":"p"},"profileAccess":{"profiles":{"profile":"opaque"}},
            "profileAccessScope":{"mode":"all","profileIds":["p"]}}});
        reply("pa_self", &mut pa);
        assert_eq!(
            pa,
            json!({"result":{"config":{"account":"p"},"accountAccess":{"accounts":{"profile":"opaque"}},
                "accountAccessScope":{"mode":"all","accountIds":["p"]}}})
        );
    }
}

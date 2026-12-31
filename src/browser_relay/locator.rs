//! Negotiated, read-only locator queries. Only the desktop can mint a usable ref.
use super::model::*;
use super::state::{Device, Lease};
use serde_json::{json, Value};
use std::sync::OnceLock;

// These two definitions are self-contained so the exported schema, tool inputs,
// and Management checks accept precisely the same CSS subset and field bounds.
fn schema(name: &str) -> &'static Value {
    static SCHEMA: OnceLock<Value> = OnceLock::new();
    &SCHEMA.get_or_init(|| {
        serde_json::from_str(include_str!("../management/v2/schema/export/browser.json"))
            .expect("browser management schema")
    })["$defs"][name]
}

pub(crate) fn query_schema() -> &'static Value {
    schema("locatorQuery")
}

pub(super) fn query(operation: &Value) -> Option<&Value> {
    operation
        .get("query")
        .filter(|q| operation["kind"] == "tab.find" && q.get("locator").is_some())
}

pub(super) fn check(device: &Device, lease: &Lease, operation: &Value) -> Result<()> {
    let uses_ref = lease.locator_refs
        && (operation.get("ref").is_some()
            || operation.pointer("/content/within").is_some()
            || operation.pointer("/action/ref").is_some()
            || operation["actions"]
                .as_array()
                .is_some_and(|actions| actions.iter().any(|a| a.get("ref").is_some())));
    if query(operation).is_some() || uses_ref {
        super::script_capabilities::require(device, lease, LOCATOR_V1)?;
    }
    if uses_ref
        && device
            .tab_observations
            .as_ref()
            .and_then(|(_, tabs)| tabs.get(&lease.view.lease_id))
            .is_some_and(|tab| {
                lease
                    .page_generation
                    .is_some_and(|generation| tab.page_generation > generation)
            })
    {
        return Err(RelayError::new("stale_ref"));
    }
    Ok(())
}

pub(super) fn take_match(query: &Value, value: &mut Value) -> Result<Value> {
    let bad = || RelayError::new("invalid_result");
    let evidence = value
        .as_object_mut()
        .and_then(|map| map.remove("match"))
        .ok_or_else(bad)?;
    let nodes = value["nodes"].as_array().ok_or_else(bad)?;
    validate_match(query, &evidence, nodes.len(), value["truncated"] == true)?;
    if value.get("coverage").is_some_and(Value::is_null) {
        return Err(bad());
    }
    for node in nodes {
        // Only emit refs accepted by the original action schema.
        let reference = node["ref"].as_str().ok_or_else(bad)?;
        if reference.len() > 256
            || !reference
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
            || !reference
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._:-".contains(&c))
            || ["value", "url", "truncated"]
                .iter()
                .any(|field| node.get(*field).is_some_and(Value::is_null))
        {
            return Err(bad());
        }
    }
    Ok(evidence)
}

fn validate_match(query: &Value, result: &Value, nodes: usize, truncated: bool) -> Result<()> {
    static MATCH: OnceLock<jsonschema::Validator> = OnceLock::new();
    let bad = || RelayError::new("invalid_result");
    let validator = MATCH
        .get_or_init(|| jsonschema::validator_for(schema("locatorMatch")).expect("match schema"));
    if !validator.is_valid(result) {
        return Err(bad());
    }
    let count = result["count"].as_u64().ok_or_else(bad)?;
    let matched = result["matched"] == true;
    let state = query["state"].as_str();
    let strict = query["strict"] != false || state == Some("actionable");
    let incomplete = truncated || nodes as u64 != count;
    let absent_ok = matches!(state, Some("hidden" | "detached"));
    if result["elapsedMs"].as_u64().is_none()
        || nodes > 100
        || nodes as u64 > count
        || incomplete && result["reason"] != "limit"
        || result.get("text").is_some() && (count != 1 || result["visible"] != true)
        || matched
            && (result.get("reason").is_some()
                || result.get("blocker").is_some()
                || count == 0 && !absent_ok
                || count > 1 && strict
                || state == Some("detached") && count != 0
                || state == Some("hidden") && result["visible"] == true
                || matches!(state, Some("visible" | "actionable")) && result["visible"] == false
                || matches!(state, Some("enabled" | "actionable")) && result["enabled"] == false)
    {
        return Err(bad());
    }
    Ok(())
}

pub(crate) fn help() -> Value {
    json!({
        "topic":"locator","capability":LOCATOR_V1,
        "tabs":"browser.tabs.list() returns active tab records. await browser.tabs.get(guestId), .new(url?, options?) or .selected() (null when unknown). New handles have goto(url), title() and url(). browser.capabilities() lists host and preferred device features. browser.capabilities(tab or guestId) lists the active lease’s negotiated capabilities.",
        "page":"tab.playwright.domSnapshot(), waitForURL(url), waitForLoadState('load' or 'domcontentloaded'). Chain getByRole(role,{name?,exact?}), getByText/getByLabel/getByPlaceholder(value,{exact?}) or locator(css), filter({hasText}), nth(index), first(), last(). Up to 8 steps, main frame only.",
        "css":"Space-separated tag, #id, .class or simple attribute compounds. See the find query pattern for allowed attributes. No escapes, pseudo-classes or other combinators.",
        "read":"count(), isVisible(), isEnabled(), innerText(), waitFor({state?,timeout?}). States: attached, detached, visible (default wait), hidden, enabled, actionable. find({locator:[{by:'text',value:'Save'}]}) returns match and nodes. No state means immediate. Check match.matched and count before using refs.",
        "write":"click({dialog}?) (see browser.docs('dialog')), dblclick(), fill(text), press(key), check(), uncheck(), setChecked(bool), selectOption(value or {label}), hover(). Each action first requires one actionable match. Optional final {timeout:1..8000, expect:{visible:{text,exact?} or {role,name?,exact?}}}. A separate read adds expect or expectError to the receipt. Never retry an uncertain write.",
        "files":"locator.setFiles(fileRefs,{checkOnly?,timeout?,title?}) requires the tab's locator and task file capabilities. If the document is unknown, await tab.read() once before checking browser.capabilities(tab). The locator finds one enabled input, then runs one file selection. See browser.docs('files').",
        "example":"const p = (await browser.tabs.get(id)).playwright; return await p.getByRole('row').nth(1).getByRole('button',{name:'Save'}).click({timeout:3000,expect:{visible:{text:'Saved'}}})"
    })
}

#[cfg(test)]
mod tests {
    use super::super::results::project_for_query;
    use super::*;
    use crate::agent_bus::mcp_browser::{validate_arguments, validate_model_arguments, SCRIPT};

    #[test]
    fn browser_locator_query_and_legacy_boundaries() {
        let valid = |query: Value| {
            let args = json!({"title":"Find","guestId":"g","query":query});
            validate_arguments("browser_find", &args).is_ok()
        };
        let css = |value: &str| json!({"locator":[{"by":"css","value":value}]});
        assert!(valid(css(
            "ul#list  li.item[aria-label='Item 2'][data-qa=ok]"
        )));
        for invalid in [
            "",
            "*",
            "a>b",
            "a+b",
            "[onclick]",
            "a:hover",
            "#3",
            "a\\b",
            ".x\n",
            "a .b ",
            "a b c d e f g h i",
            "a.a.a.a.a.a.a.a.a.a",
            "[title='a\nb']",
        ] {
            assert!(!valid(css(invalid)), "{invalid}");
        }
        let step =
            json!({"by":"role","value":"button","name":"Save","nth":-1,"hasText":"x","exact":true});
        assert!(valid(
            json!({"locator":vec![step.clone();8],"state":"actionable","strict":true,"timeoutMs":8000})
        ));
        for invalid in [
            json!({"locator":vec![step.clone();9]}),
            json!({"locator":[]}),
            json!({"locator":[step],"text":"x"}),
            json!({"locator":[step],"timeoutMs":8001}),
            json!({"locator":[step],"strict":null}),
            json!({"locator":[step],"extra":true}),
            json!({"locator":[{"by":"text","value":"a","name":"x"}]}),
            json!({"locator":[{"by":"role","value":"好".repeat(257)}]}),
            json!({"locator":[{"by":"text","value":"好".repeat(1025)}]}),
            json!({"locator":[{"by":"label","value":"a","nth":10000}]}),
            json!({"locator":[{"by":"placeholder","value":"a","nth":-2}]}),
        ] {
            assert!(!valid(invalid));
        }
        assert!(valid(json!({"text":"legacy"})));
        assert!(validate_arguments("browser_act", &json!({"title":"Wait","guestId":"g","action":{"kind":"wait","condition":{"kind":"element","query":css("a")}}})).is_err());
        assert!(validate_model_arguments(SCRIPT, &json!({"code":"return 1"})).is_ok());
        assert!(validate_model_arguments(SCRIPT, &json!({"code":"return 1","title":" "})).is_err());
    }

    #[test]
    fn browser_locator_old_protocol_and_output_budget() {
        let old = jsonschema::validator_for(schema("findQuery")).unwrap();
        let query = json!({"locator":[{"by":"role","value":"button"}]});
        assert!(old.is_valid(&json!({"role":"button","name":"Save"})));
        assert!(!old.is_valid(&query));
        let mut result = json!({"kind":"tab.find","pageGeneration":1,"snapshotId":1,"url":"about:blank",
            "nodes":[{"ref":"a","role":"button","name":"\\ ".repeat(5400),"value":"\\".repeat(16000)}],"truncated":false,
            "match":{"count":1,"matched":true,"elapsedMs":1,"visible":true,"text":"x".repeat(4096)}});
        let check = |r: Value| project_for_query(r, "tab.find", false, Some(&query));
        let projected = check(result.clone()).unwrap();
        assert!(projected.refs.is_empty());
        let body: Value =
            serde_json::from_str(projected.content["content"][0]["text"].as_str().unwrap())
                .unwrap();
        assert_eq!(body["match"]["reason"], "limit");
        assert_eq!(body["match"]["matched"], false);
        assert!(body["match"].get("text").is_none());
        result["truncated"] = json!(true);
        assert!(check(result.clone()).is_err());
        result["truncated"] = json!(false);
        result["match"] = json!({"count":1,"matched":false,"elapsedMs":1,"reason":"covered","blocker":{"role":"dialog","name":"n".repeat(129)}});
        assert!(check(result.clone()).is_err());
        result["match"]["blocker"]["name"] = json!("n".repeat(128));
        assert!(check(result.clone()).is_ok());
        result["match"]["blocker"]["extra"] = json!(true);
        assert!(check(result).is_err());
    }

    #[test]
    fn browser_locator_result_is_bound_to_original_query() {
        let query =
            json!({"locator":[{"by":"text","value":"A"}],"state":"actionable","strict":false});
        let mut result = json!({"kind":"tab.find","pageGeneration":1,"snapshotId":2,"url":"about:blank","nodes":[{"ref":"r1","role":"button","name":"A"}],"truncated":false});
        let check = |r: Value| project_for_query(r, "tab.find", false, Some(&query));
        assert!(check(result.clone()).is_err());
        assert!(project_for_query(result.clone(), "tab.find", false, None).is_ok());
        result["match"] = json!({"count":1,"matched":true,"elapsedMs":2,"visible":true,"text":"A"});
        assert_eq!(check(result.clone()).unwrap().refs, ["r1"]);
        assert!(project_for_query(result.clone(), "tab.find", false, None).is_err());
        for (field, value) in [
            ("count", json!(0)),
            ("count", json!(2)),
            ("elapsedMs", json!(-1)),
            ("unknown", json!(true)),
            ("enabled", json!(null)),
            ("visible", json!(false)),
            ("reason", json!("hidden")),
            ("text", json!("a".repeat(4097))),
            ("blocker", json!({"role":"x","name":"X"})),
        ] {
            let mut bad = result.clone();
            bad["match"][field] = value;
            assert!(check(bad).is_err(), "{field}");
        }
        result["nodes"] = json!([{"ref":"r1","role":"button","name":"A"},{"ref":"r2","role":"button","name":"A"}]);
        result["match"] = json!({"count":2,"matched":true,"elapsedMs":1});
        assert!(check(result.clone()).is_err());
        result["match"] = json!({"count":2,"matched":false,"elapsedMs":1,"reason":"ambiguous"});
        assert!(check(result.clone()).is_ok());
        result["match"] = json!({"count":101,"matched":false,"elapsedMs":1,"reason":"limit"});
        assert!(check(result.clone()).is_ok());
        result["nodes"] = json!((0..101)
            .map(|n| json!({"ref":format!("r{n}"),"role":"link","name":"A"}))
            .collect::<Vec<_>>());
        assert!(check(result).is_err());
    }
}

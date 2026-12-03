use std::collections::HashSet;
use std::sync::OnceLock;

use anyhow::Result;
use serde::de::DeserializeOwned;
use serde_json::Value;
use serde_path_to_error::Segment;

use super::project_admin::{ProjectDirectorOptions, ProjectSetup, ProjectWorkspace, Request};
use crate::agent_management::{ManagedAgentSpec, ProjectPresentationInput};

const DETAIL_LIMIT: usize = 192;
type TracedError = serde_path_to_error::Error<serde_json::Error>;

#[derive(Debug)]
pub(super) struct ArgumentDetail(pub String);

impl std::fmt::Display for ArgumentDetail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

pub(super) fn invalid(path: &str, reason: &'static str) -> anyhow::Error {
    // All paths and reasons passed here are made from static ASCII names and indices.
    let path = if path.is_empty() { "arguments" } else { path };
    let limit = DETAIL_LIMIT - reason.len() - 2;
    super::fault("invalid_arguments").context(ArgumentDetail(format!(
        "{}: {reason}", &path[..path.len().min(limit)]
    )))
}

fn public_fields() -> &'static HashSet<String> {
    fn collect(node: &Value, fields: &mut HashSet<String>) {
        match node {
            Value::Object(map) => {
                if let Some(properties) = node.get("properties").and_then(Value::as_object) {
                    fields.extend(properties.keys().filter(|key| key.is_ascii()).cloned());
                }
                for value in map.values() {
                    collect(value, fields);
                }
            }
            Value::Array(items) => {
                for value in items {
                    collect(value, fields);
                }
            }
            _ => {}
        }
    }
    static FIELDS: OnceLock<HashSet<String>> = OnceLock::new();
    FIELDS.get_or_init(|| {
        let mut fields = HashSet::from(["tool".into(), "arguments".into()]);
        for definition in super::tools::definitions() {
            collect(&definition["inputSchema"], &mut fields);
        }
        fields
    })
}

fn append_field(path: &mut String, field: &str) {
    if !path.is_empty() {
        path.push('.');
    }
    path.push_str(field);
}

fn traced(prefix: &str, error: TracedError) -> anyhow::Error {
    let message = error.inner().to_string();
    let reason = [
        "unknown variant", "unknown field", "missing field", "duplicate field",
        "invalid type", "invalid length", "invalid value",
    ]
    .into_iter()
    .find(|reason| message.starts_with(reason))
    .unwrap_or("invalid value");
    let mut path = prefix.to_owned();
    let fields = public_fields();
    // Paths can contain dynamic map keys or enum names. Only names already
    // advertised in our static tool schemas can contribute to a diagnostic.
    for segment in error.path() {
        match segment {
            Segment::Map { key } if fields.contains(key) => append_field(&mut path, key),
            Segment::Seq { index } => path.push_str(&format!("[{index}]")),
            _ => break,
        }
    }
    if matches!(reason, "missing field" | "duplicate field") {
        if let Some(field) = message.strip_prefix(reason).and_then(|rest| rest.split('`').nth(1))
            .filter(|field| fields.contains(*field) && path.rsplit('.').next() != Some(*field))
        {
            append_field(&mut path, field);
        }
    }
    invalid(&path, reason)
}

pub(super) fn parse<T: DeserializeOwned>(value: &Value, prefix: &str) -> Result<T> {
    serde_path_to_error::deserialize(value).map_err(|error| traced(prefix, error))
}

pub(super) fn parse_body<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    let mut decoder = serde_json::Deserializer::from_slice(body);
    let value = serde_path_to_error::deserialize(&mut decoder).map_err(|error| {
        if error.inner().is_syntax() || error.inner().is_eof() {
            invalid("arguments", "invalid JSON")
        } else {
            traced("", error)
        }
    })?;
    decoder.end().map_err(|_| invalid("arguments", "invalid JSON"))?;
    Ok(value)
}

pub(super) fn project_request(args: &Value) -> Result<Request> {
    serde_path_to_error::deserialize(args).or_else(|error: TracedError| {
        if matches!(error.path().iter().next(), Some(Segment::Map { key }) if key == "operation") {
            // Serde buffers internally tagged enums before validating their
            // fields. On failure, inspect the known nested DTOs to recover
            // the path that the outer buffer hid.
            let operation = &args["operation"];
            let kind = operation["kind"].as_str();
            if matches!(kind, Some("createProject" | "presentation")) {
                if let Some(value) = operation.get("presentation") {
                    parse::<ProjectPresentationInput>(value, "operation.presentation")?;
                }
            }
            if kind == Some("createProject") {
                if let Some(setup) = operation.get("setup").filter(|value| !value.is_null()) {
                    if let Some(workspace) = setup.get("workspace") {
                        parse::<ProjectWorkspace>(workspace, "operation.setup.workspace")?;
                    }
                    if let Some(director) = setup.get("director") {
                        parse::<ProjectDirectorOptions>(director, "operation.setup.director")?;
                    }
                    parse::<ProjectSetup>(setup, "operation.setup")?;
                }
            }
            if kind == Some("createHelper") {
                if let Some(spec) = operation.get("spec") {
                    parse::<ManagedAgentSpec>(spec, "operation.spec")?;
                }
            }
        }
        Err(traced("", error))
    })
}

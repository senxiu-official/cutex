//! Local, read-only backend upgrade information for a Personal Assistant.

use anyhow::Result;
use serde::Deserialize;
use serde_json::{json, Value};

use super::project_admin::VerifiedCaller;
use super::tool_arguments::{invalid, parse};
use super::{fault, Store};
use crate::upgrade::control;
use crate::upgrade::layout::{valid_label, Layout};
use crate::upgrade::state::{self, Settings, DEFAULT_RUN_LIMIT, MAX_RUN_LIMIT};

pub(super) const NAME: &str = "pa_upgrade_status";

pub(super) fn definitions() -> Vec<Value> {
    vec![json!({
        "name": NAME,
        "description": "Read saved local backend upgrade status, recent history, one run, or redacted settings. Requires the owner's upgradeRead setting.",
        "annotations": {"readOnlyHint": true},
        "inputSchema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["op"],
            "properties": {
                "op": {"type": "string", "enum": ["status", "history", "run", "settings"]},
                "limit": {"type": "integer", "minimum": 1, "maximum": MAX_RUN_LIMIT, "default": DEFAULT_RUN_LIMIT},
                "runId": {
                    "type": "string", "minLength": 1, "maxLength": 64,
                    "pattern": "^[A-Za-z0-9._-]+$", "not": {"type": "string", "enum": [".", ".."]}
                }
            },
            "oneOf": [
                {"properties": {"op": {"type": "string", "enum": ["status", "settings"]}},
                    "not": {"anyOf": [{"required": ["runId"]}, {"required": ["limit"]}]}},
                {"properties": {"op": {"type": "string", "const": "history"}}, "not": {"required": ["runId"]}},
                {"properties": {"op": {"type": "string", "const": "run"}}, "required": ["runId"], "not": {"required": ["limit"]}}
            ]
        }
    })]
}

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase", deny_unknown_fields)]
enum Operation {
    Status {},
    History {
        #[serde(default = "default_run_limit")]
        limit: usize,
    },
    Run {
        #[serde(rename = "runId")]
        run_id: String,
    },
    Settings {},
}

fn default_run_limit() -> usize {
    DEFAULT_RUN_LIMIT
}

fn operation(args: &Value) -> Result<Operation> {
    match parse(args, "")? {
        Operation::History { limit } if !(1..=MAX_RUN_LIMIT).contains(&limit) => {
            Err(invalid("limit", "outside allowed range"))
        }
        Operation::Run { ref run_id } if !valid_label(run_id) => {
            Err(invalid("runId", "invalid upgrade run ID"))
        }
        operation => Ok(operation),
    }
}

pub(super) fn call(store: &Store, caller: &VerifiedCaller, name: &str, args: &Value) -> Result<Value> {
    if name != NAME {
        return Err(fault("route_not_found"));
    }
    super::parity::require_enabled(store, caller, "upgradeRead")?;
    let operation = operation(args)?;
    let layout = Layout::detect_checked().map_err(|_| fault("upgrade_unavailable"))?;
    read_local(layout.as_ref(), operation)
}

fn read_local(layout: Option<&Layout>, operation: Operation) -> Result<Value> {
    match operation {
        Operation::Status {} => {
            let status = layout.map_or_else(control::unmanaged_status_view, control::status_view);
            Ok(status_summary(&status))
        }
        Operation::History { limit } => {
            let runs = layout.map_or_else(Vec::new, |layout| state::recent_runs(layout, limit));
            let summaries: Vec<_> = runs.into_iter()
                .map(|run| run_summary(&json!(run)))
                .collect();
            Ok(json!({"runs": summaries}))
        }
        Operation::Run { run_id } => {
            let layout = layout.ok_or_else(|| fault("run_not_found"))?;
            let run = state::try_read_run(layout, &run_id)
                .map_err(|_| fault("upgrade_unavailable"))?
                .ok_or_else(|| fault("run_not_found"))?;
            Ok(json!({"run": run_summary(&json!(run))}))
        }
        Operation::Settings {} => {
            let settings = match layout {
                Some(layout) => Settings::try_load(layout)
                    .map_err(|_| fault("upgrade_unavailable"))?
                    .view(layout),
                None => Settings::default().unmanaged_view(),
            };
            Ok(json!({"settings": settings_summary(&settings)}))
        }
    }
}

// Project fields at each level so future owner-only data stays private.
fn scalar_fields(value: &Value, fields: &[&str]) -> Value {
    if !value.is_object() {
        return Value::Null;
    }
    Value::Object(
        fields.iter().filter_map(|&field| {
            let value = value.get(field)?;
            (!value.is_object() && !value.is_array()).then(|| (field.into(), value.clone()))
        }).collect(),
    )
}

fn settings_summary(value: &Value) -> Value {
    scalar_fields(value, &[
        "channel", "checkIntervalHours", "autoStage", "autoApply", "packageRun", "packageRunBatch", "maxWaitSecs",
    ])
}

fn error_summary(value: &Value) -> Value {
    if value["code"].as_str().is_some_and(valid_label) {
        scalar_fields(value, &["code"])
    } else {
        Value::Null
    }
}

fn run_summary(run: &Value) -> Value {
    if !run.is_object() {
        return Value::Null;
    }
    let mut summary = scalar_fields(run, &[
        "runId", "kind", "fromRelease", "toRelease", "mode", "class", "phase", "createdAt", "finishedAt",
        "maxWaitSecs", "packageRun", "cancelRequested", "downtimeMs", "nativeVersion",
        "previousNativeVersion", "runtimeChange",
    ]);
    let timeline: Vec<_> = run["timeline"].as_array().into_iter().flatten()
        .map(|event| scalar_fields(event, &["phase", "at"]))
        .collect();
    summary["timeline"] = json!(timeline);
    summary["waitingCount"] = json!(run["waitingFor"].as_array().map_or(0, Vec::len));
    summary["error"] = error_summary(&run["error"]);
    summary["needsOwner"] = json!(run["phase"] == "needs-owner" || run["needsOwner"].is_object());
    summary
}

fn staging_summary(staging: &Value) -> Value {
    if !matches!(staging["state"].as_str(), Some("running" | "failed")) {
        return Value::Null;
    }
    let mut summary = scalar_fields(staging, &["state"]);
    if let Some(release) = staging["release"].as_str().filter(|release| valid_label(release)) {
        summary["release"] = json!(release);
    }
    for field in ["startedAt", "finishedAt"] {
        if let Some(at) = staging[field].as_str()
            .filter(|at| chrono::DateTime::parse_from_rfc3339(at).is_ok())
        {
            summary[field] = json!(at);
        }
    }
    summary["error"] = error_summary(&staging["error"]);
    summary
}

fn status_summary(status: &Value) -> Value {
    let mut summary = scalar_fields(status, &["managed", "serviceManager", "previousRelease", "lastCheckAt"]);
    summary["build"] = scalar_fields(
        &status["build"], &["version", "release", "commit", "builtAt", "channel"],
    );
    summary["installed"] = scalar_fields(
        &status["installed"], &["release", "sequence", "publishedAt"],
    );
    let releases: Vec<_> = status["installedReleases"].as_array().into_iter().flatten()
        .filter_map(Value::as_str)
        .filter(|release| valid_label(release))
        .collect();
    summary["installedReleases"] = json!(releases);
    summary["lastCheckError"] = error_summary(&status["lastCheckError"]);
    summary["available"] = scalar_fields(&status["available"], &[
        "release", "sequence", "publishedAt", "class", "mode", "belowFloor", "nativeVersion",
        "claudeRuntime", "desktopMinCommit",
    ]);
    summary["staged"] = scalar_fields(
        &status["staged"], &["release", "sequence", "stagedAt", "preflightOk", "nativeVersion"],
    );
    summary["staging"] = staging_summary(&status["staging"]);
    summary["run"] = run_summary(&status["run"]);
    summary["followUp"] = scalar_fields(
        &status["followUp"], &["upgradeRunId", "startedAt", "lastBatchAt", "done"],
    );
    summary["settings"] = settings_summary(&status["settings"]);
    summary
}

#[cfg(test)]
mod tests;

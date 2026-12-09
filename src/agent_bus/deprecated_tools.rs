//! Compatibility notices and aggregate counts for authenticated tool aliases.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::{mpsc, OnceLock};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Usage {
    alias: String,
    replacement: String,
    caller: String,
    runtime: String,
    count: u64,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
    entries: Vec<Usage>,
    overflow_calls: u64,
}

impl Snapshot {
    fn increment(&mut self, call: Usage) {
        if let Some(entry) = self.entries.iter_mut().find(|entry| {
            entry.alias == call.alias && entry.replacement == call.replacement
                && entry.caller == call.caller && entry.runtime == call.runtime
        }) {
            entry.count = entry.count.saturating_add(1);
        } else if self.entries.len() < 4096 {
            self.entries.push(call);
        } else {
            self.overflow_calls = self.overflow_calls.saturating_add(1);
        }
    }
}

fn path() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join("deprecated-tool-aliases-v1.json"))
}

fn read(path: &std::path::Path) -> anyhow::Result<Snapshot> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Snapshot::default()),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn diagnostics() -> Value {
    match path().and_then(|path| read(&path)) {
        Ok(snapshot) => json!({"available": true, "counters": snapshot}),
        Err(_) => json!({"available": false}),
    }
}

fn worker() -> Option<&'static mpsc::SyncSender<Usage>> {
    static WRITER: OnceLock<Option<mpsc::SyncSender<Usage>>> = OnceLock::new();
    WRITER.get_or_init(|| {
        let path = path().ok()?;
        let (sender, receiver) = mpsc::sync_channel(1024);
        std::thread::Builder::new().name("tool-alias-log".into()).spawn(move || {
            while let Ok(call) = receiver.recv() {
                let calls = std::iter::once(call).chain(receiver.try_iter().take(127));
                if write_batch(&path, calls).is_err() {
                    eprintln!("deprecated-tool-alias-counters: could not write the snapshot");
                }
            }
        }).ok()?;
        Some(sender)
    }).as_ref()
}

fn write_batch(path: &std::path::Path, calls: impl Iterator<Item = Usage>) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let lock = std::fs::OpenOptions::new().create(true).truncate(false)
        .read(true).write(true).open(path.with_extension("lock"))?;
    fs2::FileExt::lock_exclusive(&lock)?;
    let mut snapshot = read(path)?;
    for call in calls {
        snapshot.increment(call);
    }
    crate::config::atomic::write_private_pretty_json_atomic(path, &snapshot, "deprecated tool aliases")
}

/// Called once in the authenticated dispatch path, after the business result
/// is determined. Metadata stays outside action digests and stored receipts.
fn append_notice(result: &mut Value, alias: &str, replacement: &str) {
    let notice = format!("deprecated_tool_alias: {alias} -> {replacement}. Please use {replacement}.");
    if let Some(object) = result.as_object_mut() {
        let detail = object.get("detail").and_then(Value::as_str).unwrap_or_default();
        let text = if detail.is_empty() { notice } else { format!("{detail}\n{notice}") };
        object.insert("detail".into(), json!(text));
    }
}

pub(crate) fn annotate(result: &mut Value, caller: &str, alias: &str, replacement: &str) {
    append_notice(result, alias, replacement);
    let runtime = crate::session::store::shared_session_row(caller).ok().flatten()
        .and_then(|record| serde_json::to_value(record.runtime_backend).ok())
        .and_then(|value| value.as_str().map(str::to_owned)).unwrap_or_else(|| "unknown".into());
    let entry = Usage { alias: alias.into(), replacement: replacement.into(), caller: caller.into(), runtime, count: 1 };
    if worker().is_none_or(|sender| sender.try_send(entry).is_err()) {
        eprintln!("deprecated-tool-alias-counters: counter queue unavailable");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deprecated_tool_notice_preserves_the_business_result_and_counts_by_identity() {
        let mut result = json!({"ok": true, "action_id": "same", "detail": "Queued."});
        append_notice(&mut result, "agent_ask", "agent_delegate");
        assert_eq!(result["action_id"], "same");
        assert_eq!(result["detail"], "Queued.\ndeprecated_tool_alias: agent_ask -> agent_delegate. Please use agent_delegate.");
        let dir = std::env::temp_dir().join(format!("cutex-tool-alias-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("aliases.json");
        let mut snapshot = read(&path).unwrap();
        let call = |caller: &str, runtime: &str| Usage {
            alias: "agent_ask".into(), replacement: "agent_delegate".into(),
            caller: caller.into(), runtime: runtime.into(), count: 1,
        };
        snapshot.increment(call("cutex.a", "codex"));
        snapshot.increment(call("cutex.a", "codex"));
        snapshot.increment(call("cutex.a", "claude"));
        snapshot.increment(call("cutex.b", "codex"));
        crate::config::atomic::write_private_pretty_json_atomic(&path, &snapshot, "tool alias test").unwrap();
        let restarted = read(&path).unwrap();
        assert_eq!(restarted.entries.iter().map(|entry| entry.count).collect::<Vec<_>>(), [2, 1, 1]);
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
}

//! Manual scoped cleanup. Only the cache leaves of an identified Native home
//! and the backup payloads named by completed revert receipts are candidates.
//! Receipt files remain in place for input-ledger and incoming-review recovery.
use super::*;
use crate::management::v2::storage_cleanup_fs as files;
use serde_json::json;
use std::io::Read;

#[cfg(test)]
mod tests;

const REVERTS: &str = "runtime/history-reverts";

pub(in crate::management::v2) fn categorized(action: &str) -> bool {
    matches!(action, "native-cache" | "history-reverts")
}

pub(in crate::management::v2) fn allowed_payload(
    action: &str,
    path: &Path,
    fp: &files::Fingerprint,
) -> bool {
    if action == "stock-tmp" {
        return fp.cache_only(false, true);
    }
    if !fp.exclusive_payload() {
        return false;
    }
    if action == "native-cache" {
        return fp.cache_only(path.ends_with(".tmp"), false);
    }
    if path.ends_with("previous-timeline") {
        let mut names = vec!["timeline.sqlite"];
        for part in ["timeline.sqlite-shm", "timeline.sqlite-wal"] {
            if fp.entry_identity(part).is_some() {
                names.push(part)
            }
        }
        return fp.only_regular_children(&names);
    }
    fp.is_regular_file()
}

fn canonical_id(id: &str) -> bool {
    uuid::Uuid::parse_str(id).is_ok_and(|u| u.to_string() == id)
}

fn relative_text(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn owner_name(record: &CutexSessionRecord) -> &str {
    record
        .formal_agent_name
        .as_deref()
        .or(record.display_name_override.as_deref())
        .or(record.thread_name.as_deref())
        .filter(|n| !n.trim().is_empty())
        .unwrap_or(&record.cutex_session_id)
}

// Read the registry and online intents once per preview. The home recheck
// captures their metadata before they are read, outside the lifecycle gate.
struct Scope {
    sessions: std::sync::Arc<CutexSessionStore>,
    pending: BTreeSet<String>,
    registrations: String,
    intents: BTreeSet<String>,
    protected: BTreeSet<PathBuf>,
    native_owners: BTreeMap<String, BTreeSet<String>>,
}
impl Scope {
    fn load(root: &Path) -> Result<Self> {
        let sessions = preview_sessions(root)?;
        let mut registrations = String::new();
        if let Some(registry) = json(root, Path::new("runtime/agent-bus-registry.json"))? {
            let agents = registry["agents"]
                .as_object()
                .context("unrecognized runtime registry")?;
            ensure!(
                agents.values().all(Value::is_object),
                "invalid runtime registration"
            );
            registrations = serde_json::to_string(agents)?;
        }
        let mut intents = BTreeSet::new();
        if let Some(doc) = json(root, Path::new("runtime/runtime-intent/online.json"))? {
            ensure!(
                doc["version"].as_u64().is_none_or(|v| v <= 1),
                "unknown runtime intent version"
            );
            intents.extend(
                doc["intents"]
                    .as_object()
                    .context("unknown online intents")?
                    .keys()
                    .cloned(),
            );
        }
        // Index once per preview, not once for every agent × every cache.
        let mut native_owners: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut protected = BTreeSet::new();
        // Include every home, even non-UUID staging homes. A provenance
        // edge may point into a cache or at a recovery file directly.
        let agents = Path::new(PREFIX);
        let homes = if metadata(root, agents)?.is_some() {
            files::stock_children(root, agents)?
                .into_iter()
                .map(|name| agents.join(name))
                .collect::<Vec<_>>()
        } else {
            vec![]
        };
        let refs = filesystem_references(root, &homes)?;
        protected.extend(refs.paths.iter().map(|(_, path)| PathBuf::from(path)));
        for record in sessions.sessions.values() {
            let launch = record.explicit_launch.as_ref();
            for id in record
                .codex_session_id
                .iter()
                .chain(launch.map(|c| &c.native_id))
            {
                native_owners
                    .entry(id.clone())
                    .or_default()
                    .insert(record.cutex_session_id.clone());
            }
            if let Some(c) = launch {
                if let Some(id) = comparable(&c.native_home)
                    .strip_prefix(comparable(&root.join(PREFIX)))
                    .ok()
                    .and_then(|p| p.components().next())
                    .and_then(|c| c.as_os_str().to_str())
                {
                    native_owners
                        .entry(id.to_owned())
                        .or_default()
                        .insert(record.cutex_session_id.clone());
                }
            }
            for path in std::iter::once(Path::new(&record.cwd))
                .chain(record.managed_cwd.as_deref().map(Path::new))
                .chain(launch.map(|c| c.native_home.as_path()))
                .chain(launch.map(|c| c.bundle_manifest.as_path()))
                .chain(
                    record
                        .app_server_runtime
                        .as_ref()
                        .map(|b| Path::new(&b.diagnostic_journal_path)),
                )
            {
                if path.is_absolute() {
                    protected.insert(PathBuf::from(path_key(path)?));
                }
            }
        }
        Ok(Self {
            protected,
            native_owners,
            sessions,
            pending: refs.pending_creates,
            registrations,
            intents,
        })
    }

    fn classify(
        &self,
        root: &Path,
        relative: &Path,
        record: &CutexSessionRecord,
        id: &str,
    ) -> Result<Candidate> {
        if crate::session::archive::record_has_runtime_claim(record)
            || record.pending_launch_id.is_some()
            || [record.cutex_session_id.as_str(), id].iter().any(|&key| {
                self.pending.contains(key)
                    || self.registrations.contains(key)
                    || self.intents.contains(key)
            })
        {
            return Ok(decision(
                relative,
                "runtime_claim",
                "This agent is running, starting or still registered",
            ));
        }
        if !crate::runtime::lifecycle::cutex_session_host_is_local(
            &record.host_id,
            &crate::platform::host::current_host_name(),
        ) {
            return Ok(decision(
                relative,
                "owner_unknown",
                "The session is not a local session",
            ));
        }
        let target = PathBuf::from(path_key(&root.join(relative))?);
        if self
            .protected
            .range(target.clone()..)
            .next()
            .is_some_and(|path| path.starts_with(&target))
        {
            return Ok(decision(
                relative,
                "session_reference",
                "A workspace or runtime still references this path",
            ));
        }
        Ok(decision(
            relative,
            "eligible",
            "Offline agent; eligible for the selected manual cleanup",
        ))
    }
}

fn comparable(path: &Path) -> PathBuf {
    let s = relative_text(path);
    let s = s.strip_prefix("//?/").unwrap_or(&s);
    #[cfg(windows)]
    let s = s.to_lowercase();
    PathBuf::from(s)
}

fn native(root: &Path, scope: &Scope, path: &Path) -> Result<(Candidate, Value)> {
    let suffix = path.strip_prefix(PREFIX)?;
    let id = suffix
        .parent()
        .and_then(Path::to_str)
        .context("missing native ID")?;
    ensure!(
        canonical_id(id)
            && matches!(
                suffix.file_name().and_then(|n| n.to_str()),
                Some("cache" | ".tmp")
            ),
        "not a cache root"
    );
    ensure!(
        metadata(root, path)?.is_some_and(|m| m.is_dir()),
        "missing cache directory"
    );
    let base = root.join(PREFIX).join(id);
    let Some(owners) = scope.native_owners.get(id) else {
        return Ok((
            decision(
                path,
                "native_owner_missing",
                "No session is registered for this Native home",
            ),
            Value::Null,
        ));
    };
    let record = scope
        .sessions
        .sessions
        .get(owners.first().context("missing owner")?)
        .context("missing session")?;
    ensure!(
        owners.len() == 1
            && record.claude_session.is_none()
            && record.dsh_session.is_none()
            && record.codex_session_id.as_deref() == Some(id)
            && record.explicit_launch.as_ref().is_some_and(
                |c| c.native_id == id && comparable(&c.native_home) == comparable(&base)
            ),
        "ambiguous native owner"
    );
    let info = json!({"sessionId":record.cutex_session_id,"agentName":owner_name(record)});
    let home = path.parent().context("cache parent")?;
    let leaf = relative_text(path.strip_prefix(home)?);
    let target = path_key(&root.join(path))?;
    if metadata(root, &home.join("config.toml"))?.is_some() {
        let references = match configuration_references(root, home, &[]) {
            Ok(references) => references,
            Err(error) => {
                let issue = error
                    .downcast_ref::<ConfigIssue>()
                    .copied()
                    .unwrap_or(ConfigIssue::UnknownValue);
                let mut info = info;
                info["configIssue"] = json!(issue.to_string());
                return Ok((
                    decision(
                        path,
                        "native_config_unverified",
                        "Cannot verify Native configuration references",
                    ),
                    info,
                ));
            }
        };
        if references.iter().any(|value| {
            inside(value, &target)
                || value.strip_prefix("raw:").is_some_and(|raw| {
                    let v = raw.to_ascii_lowercase();
                    v.contains(&target.to_ascii_lowercase())
                        || v == leaf
                        || v.starts_with(&format!("{leaf}/"))
                })
        }) {
            return Ok((
                decision(path, "session_reference", "Configured cache path is in use"),
                info,
            ));
        }
    }
    Ok((scope.classify(root, path, record, id)?, info))
}

fn receipt(root: &Path, dir: &Path) -> Result<Value> {
    let relative = dir.join("receipt.json");
    let meta = metadata(root, &relative)?.context("missing recovery receipt")?;
    ensure!(
        meta.is_file() && meta.len() <= MAX_JSON,
        "invalid recovery receipt"
    );
    let f = files::open_archive_rollout(root, &relative)?;
    let value: Value = serde_json::from_reader(f.take(MAX_JSON + 1))?;
    ensure!(
        value["actionId"].as_str() == dir.file_name().and_then(|name| name.to_str()),
        "wrong action receipt"
    );
    Ok(value)
}

fn recovery(root: &Path, scope: &Scope, path: &Path, days: u32) -> Result<(Candidate, Value)> {
    let dir = path.parent().context("recovery directory")?;
    ensure!(
        dir.parent() == Some(Path::new(REVERTS))
            && dir
                .file_name()
                .and_then(|v| v.to_str())
                .and_then(|n| n.strip_prefix("revert-"))
                .is_some_and(canonical_id),
        "invalid revert action"
    );
    let doc = receipt(root, dir)?;
    let thread = doc["threadId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .context("no thread")?;
    let mut owners = scope
        .sessions
        .sessions
        .values()
        .filter(|r| r.app_server_thread_id() == Some(thread));
    let record = owners.next().context("missing owner")?;
    ensure!(
        owners.next().is_none()
            && record.claude_session.is_none()
            && doc
                .get("cutexSessionId")
                .is_none_or(|s| s.as_str() == Some(&record.cutex_session_id)),
        "ambiguous recovery owner"
    );
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .context("backup name")?;
    let exact = |v: &Value, expected: &Path| {
        v.as_str()
            .is_some_and(|s| comparable(Path::new(s)) == comparable(expected))
    };
    let full = root.join(path);
    let turn = if let Some(dsh) = &record.dsh_session {
        ensure!(
            doc["status"] == "completed"
                && dsh
                    .native_session_id
                    .as_deref()
                    .is_some_and(|n| doc["nativeSessionId"] == n)
                && doc["cutexSessionId"] == record.cutex_session_id
                && exact(&doc["recoveryDirectory"], &root.join(dir))
                && exact(&doc["receiptPath"], &root.join(dir).join("receipt.json")),
            "unfinished timeline swap"
        );
        if name == "previous-timeline" {
            ensure!(
                exact(&doc["previousTimeline"], &full.join("timeline.sqlite")),
                "unknown timeline"
            );
        } else {
            ensure!(
                name.ends_with(".jsonl") && exact(&doc["backupPath"], &full),
                "unknown log"
            );
        }
        &doc["revertedBeforeTurnId"]
    } else {
        ensure!(
            doc["status"] == "complete"
                && exact(&doc["backup"], &root.join(dir).join("before.jsonl")),
            "incomplete revert"
        );
        if name != "before.jsonl" {
            let index = name
                .strip_prefix("ancestor-")
                .and_then(|v| v.strip_suffix(".jsonl"))
                .context("unknown backup")?
                .parse::<usize>()?;
            ensure!(
                index > 0
                    && name == format!("ancestor-{index}.jsonl")
                    && doc["sources"]
                        .as_array()
                        .and_then(|s| s.get(index))
                        .is_some_and(|v| exact(&v["backup"], &full)),
                "unknown ancestor copy"
            );
        }
        &doc["beforeTurnId"]
    };
    let turn = turn
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 512)
        .context("no revert boundary")?;
    let removed = doc["removedTurnIds"]
        .as_array()
        .context("missing removed turns")?;
    ensure!(
        !removed.is_empty() && removed.iter().all(Value::is_string),
        "unknown turn history"
    );
    if name != "previous-timeline" {
        files::open_archive_rollout(root, path)?;
    }
    let at = metadata(root, &dir.join("receipt.json"))?
        .context("missing receipt")?
        .modified()?;
    let mut item = scope.classify(root, path, record, thread)?;
    if SystemTime::now().duration_since(at).unwrap_or_default()
        < Duration::from_secs(u64::from(days) * 86400)
    {
        item = decision(
            path,
            "recent",
            "Revert is within the selected retention window",
        );
    }
    Ok((
        item,
        json!({"sessionId":record.cutex_session_id,"agentName":owner_name(record),
        "revertId":doc["actionId"],"beforeTurnId":turn,"removedTurns":removed.len(),
        "revertedAt":chrono::DateTime::<chrono::Utc>::from(at).to_rfc3339()}),
    ))
}

fn classify(
    root: &Path,
    scope: &Scope,
    action: &str,
    path: &Path,
    days: u32,
) -> Result<(Candidate, Value)> {
    if action == "native-cache" {
        native(root, scope, path)
    } else {
        recovery(root, scope, path, days)
    }
}

// Only paths discovered by the server enter a preview. Cursors select a
// position in a fresh, ordered listing; they never name a filesystem root.
pub(in crate::management::v2) fn listing(
    root: &Path,
    action: &str,
    days: u32,
    after: Option<&str>,
) -> Result<Vec<(Candidate, Value)>> {
    let canonical = root.canonicalize()?;
    let root = canonical.as_path();
    let prefix = Path::new(if action == "native-cache" {
        PREFIX
    } else {
        REVERTS
    });
    if metadata(root, prefix)?.is_none() {
        return Ok(vec![]);
    }
    let scope = Scope::load(root)?;
    let mut items = Vec::new();
    for id in files::stock_children(root, prefix)? {
        let Some(s) = id.to_str() else { continue };
        if !canonical_id(if action == "native-cache" {
            s
        } else {
            s.strip_prefix("revert-").unwrap_or("")
        }) {
            continue;
        }
        let dir = prefix.join(s);
        let names = if action == "native-cache" {
            vec!["cache".into(), ".tmp".into()]
        } else {
            let Ok(children) = files::stock_children(root, &dir) else {
                continue;
            };
            children
        };
        for leaf in names {
            let Some(name) = leaf.to_str() else { continue };
            if name == "receipt.json" || name.len() > 256 || name.chars().any(char::is_control) {
                continue;
            }
            let path = dir.join(name);
            if after.is_some_and(|a| relative_text(&path).as_str() <= a)
                || matches!(metadata(root, &path), Ok(None))
            {
                continue;
            }
            ensure!(items.len() < MAX_ENTRIES, "too many cleanup candidates");
            items.push(
                classify(root, &scope, action, &path, days).unwrap_or_else(|_| {
                    (
                        decision(
                            &path,
                            "owner_unknown",
                            "Ownership, completion or reference information cannot be verified",
                        ),
                        Value::Null,
                    )
                }),
            );
        }
    }
    items.sort_by_key(|(c, _)| relative_text(&c.relative));
    Ok(items)
}

pub(in crate::management::v2) fn config_issue_counts(items: &[Value]) -> Value {
    // Count returned directories only. Never copy arbitrary keys into logs.
    let mut counts = json!({});
    for issue in [
        ConfigIssue::PathList,
        ConfigIssue::NamedPipe,
        ConfigIssue::InvalidPath,
        ConfigIssue::UnknownValue,
    ] {
        let code = issue.to_string();
        let count = items
            .iter()
            .filter(|item| item["configIssue"] == code)
            .count();
        counts[code] = json!(count);
    }
    counts
}

pub(in crate::management::v2) fn prepare(
    root: &Path,
    action: &str,
    path: &Path,
    days: u32,
    expected: &Value,
) -> Result<PreparedHomeRecheck> {
    let canonical = root.canonicalize()?;
    let root = canonical.as_path();
    CAPTURE.with(|s| *s.borrow_mut() = Some(Capture::default()));
    ALIASES.with(|s| *s.borrow_mut() = Some(BTreeSet::new()));
    let result = (|| -> Result<Candidate> {
        let scope = Scope::load(root)?;
        let (item, info) = classify(root, &scope, action, path, days)?;
        if info != *expected || !item.eligible {
            if action == "native-cache" {
                return Ok(decision(
                    path,
                    "changed",
                    "Eligibility changed. Preview again.",
                ));
            }
            anyhow::bail!("cleanup owner or eligibility changed");
        }
        Ok(item)
    })();
    let capture = CAPTURE.with(|s| s.borrow_mut().take()).unwrap();
    let aliases = ALIASES.with(|s| s.borrow_mut().take()).unwrap();
    ensure!(!capture.unstable, "reference evidence changed");
    let candidate = result?;
    // Mirrors archive cutover: verify cross-home provenance before the
    // bounded gate. Keep the directory membership, session/intent evidence,
    // selected home and receipt stamps in the final ticket.
    let agents = root.join(PREFIX);
    let own = root.join(path.parent().context("candidate parent")?);
    let (provenance, files) = capture
        .files
        .into_iter()
        .partition(|(p, _)| *p != agents && p.starts_with(&agents) && !p.starts_with(&own));
    let deadline = Instant::now() + REFERENCE_RECHECK_BUDGET;
    recheck_stamps(&provenance, deadline, "home references")?;
    let mut selected_aliases = BTreeSet::new();
    for (source, expected) in aliases {
        if source.starts_with(&own) {
            selected_aliases.insert((source, expected));
        } else {
            ensure!(
                Instant::now() < deadline && source.canonicalize()? == expected,
                "reference changed"
            );
        }
    }
    Ok(PreparedHomeRecheck {
        candidate,
        root: root.to_owned(),
        action: action.into(),
        files,
        aliases: selected_aliases,
    })
}

//! Resolve the current native rollout rather than an obsolete pre-revert file.
use anyhow::{ensure, Context};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use std::io::{BufRead, Read};
use std::path::{Path, PathBuf};

pub fn metadata(path: &Path) -> anyhow::Result<serde_json::Value> {
    let first = std::io::BufReader::new(std::fs::File::open(path)?)
        .lines()
        .next()
        .context("empty native history")??;
    let value: serde_json::Value = serde_json::from_str(&first)?;
    ensure!(
        value["type"] == "session_meta",
        "native history metadata missing"
    );
    Ok(value["payload"].clone())
}

// r290 P6: narrow existing-state lookup, without the legacy directory scan.
// The board can wait for a later refresh if the Native index is busy.
pub fn current_indexed(home:&Path,id:&str)->anyhow::Result<Option<PathBuf>> {
    let db=home.join("state_5.sqlite");
    if !db.is_file(){return Ok(None);}
    let connection=Connection::open_with_flags(db,OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    connection.busy_timeout(std::time::Duration::from_millis(250))?;
    let path:Option<String>=connection.query_row("SELECT rollout_path FROM threads WHERE id=?1",[id],|row|row.get(0)).optional()?;
    path.map(|path| {
        let path=Path::new(&path).canonicalize()?;
        ensure!(path.starts_with(home.join("sessions").canonicalize()?), "history outside active native sessions");
        let mut first=Vec::new();
        std::io::BufReader::new(std::fs::File::open(&path)?.take(64*1024)).read_until(b'\n',&mut first)?;
        ensure!(first.last()==Some(&b'\n'), "board metadata exceeds 64KiB or is incomplete");
        let meta:serde_json::Value=serde_json::from_slice(&first)?;
        ensure!(meta["type"]=="session_meta" && meta["payload"]["id"]==id, "native history identity mismatch");
        Ok(path)
    }).transpose()
}

pub fn current(home: &Path, id: &str) -> anyhow::Result<PathBuf> {
    current_with_timeout(home, id, std::time::Duration::from_secs(5))
}

/// Stock launch validates this history outside its authority fence.
pub(super) fn current_for_start(home: &Path, id: &str) -> anyhow::Result<PathBuf> {
    let timeout = if crate::management::v2::session_coordination::thread_holds_lane()
        || crate::agent_management::host_fence_registered()
    {
        // Preserve the original history-read budget under an outer lane.
        std::time::Duration::from_secs(5)
    } else {
        crate::store::sqlite_contention::RUNTIME_BUSY_TIMEOUT
    };
    current_with_timeout(home, id, timeout)
}

fn current_with_timeout(home: &Path, id: &str, timeout: std::time::Duration) -> anyhow::Result<PathBuf> {
    let db = home.join("state_5.sqlite");
    if db.is_file() {
        let connection = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        connection.busy_timeout(timeout)?;
        let lookup = connection
            .query_row(
                "SELECT rollout_path FROM threads WHERE id=?1",
                [id],
                |row| row.get(0),
            )
            .optional();
        let row: Option<String> = crate::store::sqlite_contention::context(
            lookup.map_err(Into::into), "native_history", "read_rollout_path", "autocommit", timeout.as_millis(),
        )?;
        if let Some(path) = row {
            return validate(home, Path::new(&path), id);
        }
    }
    let files = files(home, false)?;
    let candidates: Vec<_> = files
        .into_iter()
        .filter(|p| p.starts_with(home.join("sessions")))
        .filter(|p| {
            let name = p.file_name().unwrap_or_default().to_string_lossy();
            name.ends_with(&format!("-{id}.jsonl")) || name.contains(&format!("-{id}_"))
        })
        .collect();
    ensure!(
        candidates.len() == 1,
        "native history missing or ambiguous; current native index required"
    );
    validate(home, &candidates[0], id)
}

fn validate(home: &Path, path: &Path, id: &str) -> anyhow::Result<PathBuf> {
    let path = path.canonicalize()?;
    ensure!(
        path.starts_with(home.join("sessions").canonicalize()?),
        "history outside active native sessions"
    );
    ensure!(
        metadata(&path)?["id"] == id,
        "native history identity mismatch"
    );
    Ok(path)
}
fn files(home: &Path, archived: bool) -> anyhow::Result<Vec<PathBuf>> {
    let mut pending = vec![home.join("sessions")];
    if archived && home.join("archived_sessions").is_dir() {
        pending.push(home.join("archived_sessions"));
    }
    let mut found = Vec::new();
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(directory)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                pending.push(entry.path());
            } else if entry.file_type()?.is_file() {
                found.push(entry.path());
            }
        }
    }
    Ok(found)
}

/// The immutable prefix a rollout inherits (`session_meta.history_base`, set
/// by native revert and fork): the prefix file and the byte length of it that
/// belongs to this history. `None` for a self-contained rollout.
pub fn history_base(home: &Path, source: &Path) -> anyhow::Result<Option<(PathBuf, u64)>> {
    HistoryChain::new(home).base(source)
}

/// A lazy inventory scoped to this scan. Keep ambiguity explicit and never
/// retain paths across independent requests (rollouts can move to archives).
pub(super) struct HistoryChain<'a> {
    home: &'a Path,
    candidates: Option<std::collections::HashMap<String, Option<PathBuf>>>,
    #[cfg(test)]
    enumerations: usize,
}

impl<'a> HistoryChain<'a> {
    pub(super) fn new(home: &'a Path) -> Self {
        Self { home, candidates: None, #[cfg(test)] enumerations: 0 }
    }

    pub(super) fn base(&mut self, source: &Path) -> anyhow::Result<Option<(PathBuf, u64)>> {
        let meta = metadata(source)?;
        let Some(id) = meta["history_base"]["thread_id"].as_str() else {
            return Ok(None);
        };
        uuid::Uuid::parse_str(id)?;
        let end = meta["history_base"]["end_byte_offset"]
            .as_u64().context("history base end offset missing")?;
        let home = self.home.canonicalize()?;
        if self.candidates.is_none() {
            #[cfg(test)]
            { self.enumerations += 1; }
            let mut candidates = std::collections::HashMap::new();
            for path in files(&home, true)? {
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                let Some(stem) = name.strip_suffix(".jsonl") else { continue };
                // Match the exact original spelling, including simple and URN UUIDs.
                for (at, _) in stem.rmatch_indices(['-', '_']) {
                    let suffix = &stem[at+1..];
                    if suffix.len() > 45 { break; }
                    if uuid::Uuid::parse_str(suffix).is_ok() {
                        candidates.entry(suffix.to_owned()).and_modify(|v| *v = None)
                            .or_insert_with(|| Some(path.clone()));
                    }
                }
            }
            self.candidates = Some(candidates);
        }
        let prefix = self.candidates.as_ref().and_then(|map| map.get(id)).and_then(Option::as_ref)
            .with_context(|| format!("history dependency missing or ambiguous: {id}"))?
            .canonicalize()?;
        ensure!(prefix.starts_with(&home), "history dependency outside native home");
        Ok(Some((prefix, end)))
    }
}

/// Copy every immutable source referenced by this rollout, for manual recovery.
/// The native API remains responsible for the actual history mutation.
pub fn recovery_sources(home: &Path, source: &Path) -> anyhow::Result<Vec<PathBuf>> {
    let home = home.canonicalize()?;
    let mut source = source.canonicalize()?;
    let mut result = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut candidates: Option<Vec<PathBuf>> = None;
    loop {
        ensure!(
            source.starts_with(&home),
            "history dependency outside native home"
        );
        ensure!(
            seen.insert(source.clone()),
            "cyclic native history reference"
        );
        let meta = metadata(&source)?;
        result.push(source);
        let Some(id) = meta["history_base"]["thread_id"].as_str() else {
            break;
        };
        uuid::Uuid::parse_str(id)?;
        let paths = match &candidates {
            Some(paths) => paths,
            None => candidates.insert(files(&home, true)?),
        };
        let matches: Vec<_> = paths
            .iter()
            .filter(|p| {
                let name = p.file_name().unwrap_or_default().to_string_lossy();
                name.ends_with(&format!("-{id}.jsonl")) || name.ends_with(&format!("_{id}.jsonl"))
            })
            .collect();
        ensure!(
            matches.len() == 1,
            "history dependency missing or ambiguous: {id}"
        );
        source = matches[0].canonicalize()?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn one_inventory_per_chain_handles_archives_and_rejects_duplicates() {
        let home = std::env::temp_dir().join(format!("history-chain-{}", uuid::Uuid::new_v4()));
        let active = home.join("sessions");
        let archive = home.join("archived_sessions");
        std::fs::create_dir_all(&active).unwrap();
        std::fs::create_dir_all(&archive).unwrap();
        let mut current = active.join("current.jsonl");
        let mut chain = HistoryChain::new(&home);
        let mut ids = Vec::new();
        for i in 0..30 {
            let id = uuid::Uuid::new_v4().to_string();
            let next = archive.join(format!("base_{id}.jsonl"));
            std::fs::write(&current, serde_json::json!({"type":"session_meta",
                "payload":{"history_base":{"thread_id":id,"end_byte_offset":i}}}).to_string()).unwrap();
            ids.push((id, current, next.clone()));
            current = next;
        }
        std::fs::write(&current, "{}").unwrap();
        for (i, (_, path, next)) in ids.iter().enumerate() {
            assert_eq!(chain.base(path).unwrap(), Some((next.canonicalize().unwrap(), i as u64)));
        }
        assert_eq!(chain.enumerations, 1);
        std::fs::write(active.join(format!("duplicate-{}.jsonl",ids[0].0)), "{}").unwrap();
        assert!(history_base(&home, &ids[0].1).is_err());
        std::fs::remove_dir_all(&home).unwrap();
    }

    #[test]
    fn index_selects_reverted_history_and_backup_follows_immutable_ancestors() {
        let root =
            std::env::temp_dir().join(format!("cutex-history-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(root.join("sessions")).unwrap();
        // current()/recovery_sources() return canonical paths on every platform.
        let root = root.canonicalize().unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let rollout = uuid::Uuid::new_v4().to_string();
        let old = root
            .join("sessions")
            .join(format!("rollout-date-{id}.jsonl"));
        let current_path = root
            .join("sessions")
            .join(format!("rollout-date-{id}_{rollout}.jsonl"));
        for (path, base) in [
            (&old, serde_json::Value::Null),
            (&current_path, serde_json::json!({"thread_id":id})),
        ] {
            std::fs::write(
                path,
                serde_json::json!({"type":"session_meta","payload":{"id":id,"history_base":base}})
                    .to_string(),
            )
            .unwrap();
        }
        assert!(current(&root, &id).is_err()); // no index: never guess the obsolete file
        let connection = Connection::open(root.join("state_5.sqlite")).unwrap();
        connection
            .execute_batch("CREATE TABLE threads (id TEXT, rollout_path TEXT)")
            .unwrap();
        connection
            .execute(
                "INSERT INTO threads VALUES (?1,?2)",
                [&id, current_path.to_str().unwrap()],
            )
            .unwrap();
        assert_eq!(current(&root, &id).unwrap(), current_path);
        assert_eq!(
            recovery_sources(&root, &current_path).unwrap(),
            vec![current_path.clone(), old.clone()]
        );
        std::fs::remove_file(&current_path).unwrap();
        assert!(current(&root, &id).is_err()); // never fall back to the deleted turns
        drop(connection);
        std::fs::remove_dir_all(root).unwrap();
    }
}
